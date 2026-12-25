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

use goose_ir::DataType;
use goose_ir::RangeOffset;
use goose_ir::decimal;
use goose_ir::types::OrderedF64;
use goose_vector::ColumnBuilder;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;

use super::*;
use crate::error::ExecError;
use crate::operators::hash_agg::DecimalAverage;
use crate::operators::hash_agg::WideDecimal;
use crate::operators::hash_agg::moments::HigherMoments;

pub enum Output {
    Bool(MutableBitmap),
    Int(MutableBuffer<i64>),
    UInt(MutableBuffer<u64>),
    Double(MutableBuffer<f64>),
    Decimal(MutableBuffer<i128>, u8, i8),
    Winners(Vec<u32>),
    Values(Box<ColumnBuilder>),
    Null(usize),
}
pub struct Column {
    pub(super) values: Output,
    valid: Option<MutableBitmap>,
    len: usize,
    capacity: usize,
    value_memory: MemoryReservation,
}
impl Column {
    pub fn new(
        dt: &DataType,
        expr: &WindowExpr,
        pool: Option<Arc<MemoryPool>>,
        rows: usize,
    ) -> Self {
        let func = expr.func;
        Self {
            values: match dt {
                DataType::Null => Output::Null(0),
                _ if func.is_offset() && expr.args.len() == 3 => {
                    Output::Values(Box::new(ColumnBuilder::with_capacity(dt, rows)))
                }
                _ if func.is_value() => Output::Winners(Vec::with_capacity(rows)),
                _ if matches!(func, WindowFunc::Min | WindowFunc::Max) => {
                    Output::Winners(Vec::with_capacity(rows))
                }
                DataType::Boolean => Output::Bool(MutableBitmap::with_capacity(rows)),
                DataType::Int64 => Output::Int(MutableBuffer::with_capacity(rows)),
                DataType::UInt64 => Output::UInt(MutableBuffer::with_capacity(rows)),
                DataType::Float64 => Output::Double(MutableBuffer::with_capacity(rows)),
                DataType::Decimal(p, s) => {
                    Output::Decimal(MutableBuffer::with_capacity(rows), *p, *s)
                }
                _ => Output::Values(Box::new(ColumnBuilder::with_capacity(dt, rows))),
            },
            valid: None,
            len: 0,
            capacity: rows,
            value_memory: MemoryReservation::new(pool, "WindowExecValues"),
        }
    }
    fn ensure_valid_bitmap(&mut self) -> &mut MutableBitmap {
        let len = self.len;
        let capacity = self.capacity.max(len);
        self.valid.get_or_insert_with(|| {
            let mut bm = MutableBitmap::with_capacity(capacity);
            if len > 0 {
                bm.append_range(None, len);
            }
            bm
        })
    }
    fn present(&mut self, v: bool) {
        if let Some(bm) = &mut self.valid {
            bm.push(v);
        } else if !v {
            self.ensure_valid_bitmap().push(false);
        }
        self.len += 1;
    }
    pub(super) fn append_validity_chunks(
        &mut self,
        chunks: &[Option<goose_vector::Bitmap>],
        chunk_lens: &[usize],
    ) {
        let total: usize = chunk_lens.iter().sum();
        let any_null = chunks.iter().any(Option::is_some);
        if self.valid.is_none() && !any_null {
            self.len += total;
            return;
        }
        let bm = self.ensure_valid_bitmap();
        for (chunk, &len) in chunks.iter().zip(chunk_lens) {
            if len > 0 {
                bm.append_range(chunk.as_ref(), len);
            }
        }
        self.len += total;
    }
    pub(super) fn integer(&mut self, v: i64, valid: bool) {
        if let Output::Int(b) = &mut self.values {
            b.push(v)
        } else {
            unreachable!()
        };
        self.present(valid);
    }
    pub(super) fn float(&mut self, v: f64, valid: bool) {
        if let Output::Double(b) = &mut self.values {
            b.push(v)
        } else {
            unreachable!()
        };
        self.present(valid);
    }
    pub(super) fn scalar(&mut self, v: ScalarValue) -> exn::Result<(), ExecError> {
        let valid = !v.is_null();
        match (&mut self.values, v) {
            (Output::Bool(b), ScalarValue::Boolean(x)) => b.push(x),
            (Output::Int(b), ScalarValue::Int64(x)) => b.push(x),
            (Output::UInt(b), ScalarValue::UInt64(x)) => b.push(x),
            (Output::Double(b), ScalarValue::Float64(x)) => b.push(x),
            (Output::Decimal(b, ..), ScalarValue::Decimal128(x, ..)) => b.push(x),
            (Output::Bool(b), ScalarValue::Null(_)) => b.push(false),
            (Output::Int(b), ScalarValue::Null(_)) => b.push(0),
            (Output::UInt(b), ScalarValue::Null(_)) => b.push(0),
            (Output::Double(b), ScalarValue::Null(_)) => b.push(0.0),
            (Output::Decimal(b, ..), ScalarValue::Null(_)) => b.push(0),
            (Output::Null(n), ScalarValue::Null(_)) => *n += 1,
            (Output::Values(values), v) => {
                let payload = match &v {
                    ScalarValue::Utf8(s) => s.capacity(),
                    ScalarValue::Binary(b) => b.capacity(),
                    ScalarValue::Variant(v) => v.as_bytes().len(),
                    _ => 0,
                };
                self.value_memory.try_grow(
                    payload
                        .saturating_add(std::mem::size_of::<ScalarValue>())
                        .saturating_mul(2),
                )?;
                return values.append_scalar(&v).map_err(ExecError::from_vector);
            }
            _ => {
                return Err(exn::Exn::new(ExecError::type_mismatch(
                    "Window result type mismatch",
                )));
            }
        };
        self.present(valid);
        Ok(())
    }
    fn gather(&mut self, input: &FlatVector, row: Option<usize>) {
        let valid = row.is_some_and(|i| input.nulls().is_none_or(|bitmap| bitmap.is_set(i)));
        match &mut self.values {
            Output::Winners(rows) => rows.push(row.unwrap_or(0) as u32),
            Output::Null(len) => *len += 1,
            _ => unreachable!("unsupported gather output"),
        }
        self.present(valid);
    }
    pub fn finish(
        self,
        input: Option<&FlatVector>,
    ) -> exn::Result<(Vector, MemoryReservation), ExecError> {
        let memory = self.value_memory;
        let n = self.valid.map(MutableBitmap::freeze);
        let flat = match self.values {
            Output::Bool(b) => FlatVector::Boolean {
                values: b.freeze(),
                nulls: n,
                len: self.len,
            },
            Output::Int(b) => FlatVector::Int64 {
                values: b.freeze(),
                nulls: n,
            },
            Output::UInt(b) => FlatVector::UInt64 {
                values: b.freeze(),
                nulls: n,
            },
            Output::Double(b) => FlatVector::Float64 {
                values: b.freeze(),
                nulls: n,
            },
            Output::Decimal(b, p, s) => FlatVector::Decimal128 {
                values: b.freeze(),
                precision: p,
                scale: s,
                nulls: n,
            },
            Output::Values(values) => return Ok((values.finish(), memory)),
            // The stage reserves winner indices, validity, and result descriptors.
            // Keep variable-width payloads shared with the charged prepared input.
            Output::Winners(rows) => input
                .expect("extremum input")
                .take_shared(&rows)
                .with_validity(n),
            Output::Null(len) => return Ok((Vector::new_null(DataType::Null, len), memory)),
        };
        Ok((Vector::Flat(flat), memory))
    }
}
#[derive(Clone, Copy, Debug)]
pub enum OffsetTarget {
    InBounds(usize),
    OutOfBounds,
    Null,
}

impl OffsetTarget {
    pub fn map_in_bounds(self, f: impl FnOnce(usize) -> usize) -> Self {
        match self {
            Self::InBounds(i) => Self::InBounds(f(i)),
            other => other,
        }
    }
}

pub fn resolve_offset_target(
    func: WindowFunc,
    offset: Option<ScalarValue>,
    index: usize,
    len: usize,
) -> exn::Result<OffsetTarget, ExecError> {
    // Any integer width is a valid offset. An offset larger than the address space
    // cannot reach a row, so it saturates and resolves to the default value.
    let delta = match offset {
        None => 1,
        Some(ScalarValue::Null(_)) => return Ok(OffsetTarget::Null),
        Some(value) => match value.as_integer() {
            Some(n) if n >= 0 => usize::try_from(n).unwrap_or(usize::MAX),
            Some(_) => exn::bail!(ExecError::invalid_sql("Window offset must be non-negative")),
            None => exn::bail!(ExecError::type_mismatch("Window offset must be an integer")),
        },
    };
    let pos = if func == WindowFunc::Lag {
        index.checked_sub(delta)
    } else {
        index.checked_add(delta)
    };
    Ok(pos
        .filter(|&at| at < len)
        .map_or(OffsetTarget::OutOfBounds, OffsetTarget::InBounds))
}

/// Sliding float sum that never subtracts, so rounding, infinities and NaN depend
/// only on the values inside the frame. Values leave in arrival order through two
/// stacks: each value moves from the back to the front stack at most once, so
/// advancing both frame bounds costs amortized O(1) additions per row.
#[derive(Default)]
struct FloatWindow {
    /// Older values as suffix sums; the last entry is the sum of all of them.
    front: Vec<f64>,
    back: Vec<f64>,
    back_sum: f64,
    /// A caller that restarts its frame can stop retaining values to bound memory.
    unretained: bool,
}

impl FloatWindow {
    pub fn push(&mut self, value: f64) {
        self.back_sum += value;
        if !self.unretained {
            self.back.push(value);
        }
    }

    /// Removes the oldest value.
    fn pop(&mut self) {
        debug_assert!(!self.unretained, "an unretained window must restart");
        if self.front.is_empty() {
            let mut sum = 0.0;
            for value in self.back.drain(..).rev() {
                sum += value;
                self.front.push(sum);
            }
            self.back_sum = 0.0;
        }
        self.front.pop();
    }

    pub fn sum(&self) -> f64 {
        self.front
            .last()
            .map_or(self.back_sum, |front| front + self.back_sum)
    }

    pub fn retained_bytes(&self) -> usize {
        (self.front.capacity() + self.back.capacity()) * size_of::<f64>()
    }
}

/// Exact sliding numeric accumulator shared by in-memory and spilled window frames.
#[derive(Default)]
pub struct SlidingNumericAcc {
    count: i64,
    integer: i128,
    decimal: WideDecimal,
    float: FloatWindow,
}

impl SlidingNumericAcc {
    /// Empties a float frame so the caller can fold its next frame from the start.
    pub fn reset_float(&mut self) {
        self.count = 0;
        self.float = FloatWindow {
            unretained: self.float.unretained,
            ..FloatWindow::default()
        };
    }

    /// Keeps the current float sum but releases the values retained to remove
    /// them later. A frame that drops a value must then restart its fold.
    pub(super) fn stop_retaining(&mut self) {
        self.float = FloatWindow {
            back_sum: self.float.sum(),
            unretained: true,
            ..FloatWindow::default()
        };
    }

    /// Whether float values can leave the frame without restarting it.
    pub(super) fn removes_floats(&self) -> bool {
        !self.float.unretained
    }

    /// Bytes held to remove float values from the frame later.
    pub fn retained_bytes(&self) -> usize {
        self.float.retained_bytes()
    }

    fn add_float(&mut self, value: f64, sign: i64) {
        if sign > 0 {
            self.float.push(value);
        } else {
            self.float.pop();
        }
    }

    fn add_flat(&mut self, func: WindowFunc, vals: Option<&FlatVector>, row: usize, sign: i64) {
        self.count += sign;
        if func == WindowFunc::Count {
            return;
        }
        let s = i128::from(sign);
        let vals = vals.unwrap();
        goose_vector::for_each_int_flat!(
            vals,
            |values, _| self.integer += i128::from(values[row]) * s,
            match vals {
                FlatVector::Decimal128 { values, .. } if sign > 0 => self.decimal.add(values[row]),
                FlatVector::Decimal128 { values, .. } => self.decimal.sub(values[row]),
                FlatVector::Float32 { values, .. } => self.add_float(f64::from(values[row]), sign),
                FlatVector::Float64 { values, .. } => self.add_float(values[row], sign),
                _ => {}
            }
        );
    }

    pub fn add_scalar(&mut self, func: WindowFunc, value: ScalarValue, sign: i64) {
        if value.is_null() {
            return;
        }
        self.count += sign;
        if func == WindowFunc::Count {
            return;
        }
        match value {
            ScalarValue::Decimal128(v, ..) if sign > 0 => self.decimal.add(v),
            ScalarValue::Decimal128(v, ..) => self.decimal.sub(v),
            ScalarValue::Float32(v) => self.add_float(f64::from(v), sign),
            ScalarValue::Float64(v) => self.add_float(v, sign),
            v => self.integer += v.as_integer().unwrap_or_default() * i128::from(sign),
        }
    }

    pub fn finalize_scalar(
        &self,
        func: WindowFunc,
        input_type: &DataType,
        output_type: &DataType,
    ) -> exn::Result<ScalarValue, ExecError> {
        if func == WindowFunc::Count {
            return Ok(ScalarValue::Int64(self.count));
        }
        if self.count == 0 {
            return Ok(ScalarValue::Null(output_type.clone()));
        }
        match (func, input_type) {
            (WindowFunc::Sum, DataType::Decimal(_, scale)) => {
                let sum = self
                    .decimal
                    .sum()
                    .map_err(|_| ExecError::overflow("Window decimal SUM overflow"))?;
                let prec = match output_type {
                    DataType::Decimal(p, _) => *p,
                    _ => 38,
                };
                if sum.unsigned_abs() >= 10u128.pow(u32::from(prec)) {
                    exn::bail!(ExecError::overflow("Window decimal SUM overflow"));
                }
                Ok(ScalarValue::Decimal128(sum, prec, *scale))
            }
            (WindowFunc::Avg, DataType::Decimal(_, scale)) => Ok(DecimalAverage {
                total: self.decimal,
                count: self.count as u64,
                scale: *scale,
            }
            .finish()),
            (WindowFunc::Sum, dt) if dt.is_float() => Ok(ScalarValue::Float64(self.float.sum())),
            (WindowFunc::Sum, dt) if dt.is_unsigned_integer() => Ok(ScalarValue::UInt64(
                u64::try_from(self.integer)
                    .map_err(|_| ExecError::overflow("Window unsigned SUM overflow"))?,
            )),
            (WindowFunc::Sum, _) => Ok(ScalarValue::Int64(
                i64::try_from(self.integer)
                    .map_err(|_| ExecError::overflow("Window integer SUM overflow"))?,
            )),
            (WindowFunc::Avg, dt) if dt.is_float() => {
                Ok(ScalarValue::Float64(self.float.sum() / self.count as f64))
            }
            (WindowFunc::Avg, _) => Ok(ScalarValue::Float64(DecimalAverage::int_value(
                self.integer,
                self.count as u64,
            ))),
            _ => Err(ExecError::internal("Unsupported sliding window aggregate").into()),
        }
    }
}

/// Two monotonically advancing endpoints, shared by memory and spill. Each
/// cursor reads at most one partition and stops before the next excluded key.
#[derive(Default)]
pub(super) struct FrameBounds {
    positions: [usize; 2],
}

impl FrameBounds {
    pub fn get(
        &mut self,
        expr: &WindowExpr,
        row: usize,
        peer: &std::ops::Range<usize>,
        partition: &std::ops::Range<usize>,
        mut key: impl FnMut(usize, usize) -> exn::Result<ScalarValue, ExecError>,
    ) -> exn::Result<(usize, usize), ExecError> {
        let base = partition.start;
        let (lo, hi) = match expr.frame {
            Some(WindowFrame::Rows { start, end }) => {
                let at = |b, end| base + endpoint(b, row - base, partition.len(), end);
                let a = at(start, false);
                return Ok((a, at(end, true).max(a)));
            }
            None => return Ok((base, peer.end.max(base))),
            Some(WindowFrame::Range { start, end })
                if start.offset().is_none() && end.offset().is_none() =>
            {
                let at = |b, p: usize| match b {
                    FrameBound::UnboundedPreceding => base,
                    FrameBound::UnboundedFollowing => partition.end,
                    FrameBound::CurrentRow => p,
                    FrameBound::Preceding(_) | FrameBound::Following(_) => {
                        unreachable!("checked above")
                    }
                };
                let a = at(start, peer.start);
                return Ok((a, at(end, peer.end).max(a)));
            }
            Some(WindowFrame::Range { start, end }) => (start, end),
        };
        if row != peer.start {
            return Ok(self.interval());
        }
        let current = key(2, row)?;
        let order = &expr.order_by[0];
        let is_timestamp = matches!(current, ScalarValue::TimestampMicros(_));
        for (i, bound) in [lo, hi].into_iter().enumerate() {
            let pos = &mut self.positions[i];
            // NULL peers define offset bounds, but unbounded ends still span the partition.
            let Some(offset) = bound.offset().filter(|_| !current.is_null()) else {
                *pos = match bound {
                    FrameBound::UnboundedPreceding => base,
                    FrameBound::UnboundedFollowing => partition.end,
                    _ if i == 0 => peer.start,
                    _ => peer.end,
                };
                continue;
            };
            let is_before = |candidate: &ScalarValue| -> bool {
                if candidate.is_null() {
                    order.nulls_first
                } else {
                    let subtract = bound.is_preceding() == order.asc;
                    let cmp = compare_offset(candidate, &current, offset, subtract);
                    let cmp = if order.asc { cmp } else { cmp.reverse() };
                    cmp.is_lt() || (i == 1 && cmp.is_eq())
                }
            };
            // Calendar-month clamping on TimestampMicros preserves time-of-day, so
            // `current +/- months` is not monotonic across consecutive peers.
            let non_monotonic = is_timestamp
                && matches!(
                    offset,
                    RangeOffset::Interval { months, .. } if months != 0
                );
            if non_monotonic {
                let mut left = base;
                let mut right = partition.end;
                while left < right {
                    let mid = left + (right - left) / 2;
                    let candidate = key(i, mid)?;
                    if is_before(&candidate) {
                        left = mid + 1;
                    } else {
                        right = mid;
                    }
                }
                *pos = left;
            } else {
                *pos = (*pos).max(base);
                while *pos < partition.end {
                    let candidate = key(i, *pos)?;
                    if !is_before(&candidate) {
                        break;
                    }
                    *pos += 1;
                }
            }
        }
        Ok(self.interval())
    }

    fn interval(&self) -> (usize, usize) {
        let [a, b] = self.positions;
        (a, b.max(a))
    }
}

/// Compare a - b with n / 10^scale in integer units of 2^-1074 / 10^scale.
pub fn compare_float_difference(a: f64, b: f64, n: u128, scale: i8) -> Ordering {
    if !a.is_finite() || !b.is_finite() {
        return OrderedF64(a).cmp(&OrderedF64(b));
    }
    compare_float_sum([a, -b, 0.0], n, scale)
}

/// Compare a - b with a finite offset without rounding a +/- offset. Infinite
/// and NaN keys only match their own peers.
fn compare_float_offset(a: f64, b: f64, offset: f64) -> Ordering {
    if !a.is_finite() || !b.is_finite() {
        return OrderedF64(a).cmp(&OrderedF64(b));
    }
    compare_float_sum([a, -b, -offset], 0, 0)
}

/// Compare the exact sum of finite doubles with n / 10^scale in integer units of
/// 2^-1074 / 10^scale. Three doubles scaled by at most 10^38 need at most
/// 1024 + 2 + 1074 + 127 bits. Signed accumulators leave room to add four terms
/// before carrying.
fn compare_float_sum(terms: [f64; 3], n: u128, scale: i8) -> Ordering {
    let mut limbs = [0i128; 35];
    let mut add = |mantissa: u128, shift: usize, factor: u128, sign: i128| {
        // The shifted 53-bit mantissa fits in u128. Keep both halves of the product.
        let (lo, hi) = (mantissa << (shift % 64)).carrying_mul(factor, 0);
        let words = [lo as u64, (lo >> 64) as u64, hi as u64, (hi >> 64) as u64];
        for (limb, word) in limbs[shift / 64..].iter_mut().zip(words) {
            *limb += sign * i128::from(word);
        }
    };
    let factor = 10u128.pow(scale as u32);
    for value in terms {
        let bits = value.abs().to_bits();
        let exponent = (bits >> 52) as usize;
        let fraction = bits & ((1 << 52) - 1);
        // In units of the smallest subnormal, exponents 0 and 1 both shift by zero.
        let mantissa = if exponent == 0 {
            fraction
        } else {
            fraction | (1 << 52)
        };
        let sign = if value.is_sign_negative() { -1 } else { 1 };
        add(mantissa.into(), exponent.saturating_sub(1), factor, sign);
    }
    add(1, 1074, n, -1);

    let mut carry = 0;
    let mut remainder = 0u64;
    for limb in limbs {
        let sum = limb + carry;
        remainder |= sum as u64;
        carry = sum >> 64;
    }
    carry.cmp(&0).then(remainder.cmp(&0))
}

pub(super) fn ntile_bucket(index: usize, total: usize, n: i64) -> exn::Result<i64, ExecError> {
    if n <= 0 {
        exn::bail!(ExecError::invalid_sql(
            "NTILE bucket count must be positive"
        ));
    }
    let buckets = n as u128;
    let total = total as u128;
    let idx = index as u128;
    let base = total / buckets;
    let rem = total % buckets;
    let split = rem * (base + 1);
    let bucket = if idx < split {
        idx / (base + 1) + 1
    } else {
        rem + (idx - split) / base + 1
    };
    Ok(bucket as i64)
}

fn temporal_micros(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Date32(days) => {
            Some(i128::from(*days) * i128::from(goose_function::temporal::MICROS_PER_DAY))
        }
        ScalarValue::TimestampMicros(micros) => Some(i128::from(*micros)),
        _ => None,
    }
}

/// Compare a key to current +/- offset. Decimal differences can span 39
/// digits, so compare unsigned magnitudes and only scale the coarser side.
pub fn compare_offset(
    candidate: &ScalarValue,
    current: &ScalarValue,
    offset: RangeOffset,
    subtract: bool,
) -> Ordering {
    if let RangeOffset::Interval { months, micros } = offset {
        let cur = temporal_micros(current).expect("temporal ORDER BY key");
        let cand = temporal_micros(candidate).expect("same temporal ORDER BY type");
        let shifted = if months != 0 {
            let signed_months = if subtract { -months } else { months };
            match goose_function::temporal::date_add(
                goose_ir::types::TemporalUnit::Month,
                signed_months,
                cur,
            ) {
                Ok(v) => v,
                Err(_) => {
                    return if subtract {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    };
                }
            }
        } else {
            cur
        };
        let target = if subtract {
            shifted - i128::from(micros)
        } else {
            shifted + i128::from(micros)
        };
        return cand.cmp(&target);
    }
    let float = |v: &ScalarValue| match v {
        ScalarValue::Float32(x) => f64::from(*x),
        ScalarValue::Float64(x) => *x,
        _ => unreachable!("floating ORDER BY key"),
    };
    let Some((x, scale)) = decimal::coefficient(current) else {
        let (x, y) = (float(current), float(candidate));
        return match offset {
            RangeOffset::Exact(n, s) if subtract => {
                compare_float_difference(x, y, n as u128, s).reverse()
            }
            RangeOffset::Exact(n, s) => compare_float_difference(y, x, n as u128, s),
            RangeOffset::Float(f) if subtract => compare_float_offset(x, y, f.0).reverse(),
            RangeOffset::Float(f) => compare_float_offset(y, x, f.0),
            RangeOffset::Interval { .. } => unreachable!(),
        };
    };
    let (y, _) = decimal::coefficient(candidate).expect("same ORDER BY type");
    let (a, b) = if subtract { (x, y) } else { (y, x) };
    let distance = a.abs_diff(b);
    let cmp = if a < b {
        Ordering::Less
    } else {
        match offset {
            RangeOffset::Exact(n, s) => {
                let factor = 10u128.pow(u32::from(scale.abs_diff(s)));
                if scale < s {
                    distance.saturating_mul(factor).cmp(&(n as u128))
                } else {
                    distance.cmp(&(n as u128).saturating_mul(factor))
                }
            }
            RangeOffset::Float(f) => compare_float_difference(f.0, 0.0, distance, scale).reverse(),
            RangeOffset::Interval { .. } => unreachable!(),
        }
    };
    if subtract { cmp.reverse() } else { cmp }
}

/// Frame endpoints advance monotonically. Keep exact counts, a signed 192-bit accumulator for
/// decimal sums, including bounded ROWS frames, and a two-stack window for float sums.
pub fn compute(
    w: &PreparedWindow,
    batch: &RowVector,
    rows: &[u32],
    peers: &[std::ops::Range<usize>],
    ordering: &[FlatVector],
    out: &mut Column,
) -> exn::Result<(), ExecError> {
    let func = w.expr.func;
    if func.is_offset() {
        return offset_values(w, batch, rows, out);
    }
    if func.is_rank() {
        for (d, peer) in peers.iter().enumerate() {
            for i in peer.clone() {
                out.integer(
                    match func {
                        WindowFunc::RowNumber => i + 1,
                        WindowFunc::Rank => peer.start + 1,
                        WindowFunc::DenseRank => d + 1,
                        _ => unreachable!(),
                    } as i64,
                    true,
                );
            }
        }
        return Ok(());
    }
    if func == WindowFunc::Ntile {
        let buckets = w.values.as_ref().unwrap();
        let total = rows.len();
        for (i, &r) in rows.iter().enumerate() {
            match buckets.get_scalar(r as usize) {
                ScalarValue::Null(_) => out.integer(0, false),
                ScalarValue::Int64(n) => out.integer(ntile_bucket(i, total, n)?, true),
                other => {
                    let Some(n) = other.as_integer().and_then(|v| i64::try_from(v).ok()) else {
                        exn::bail!(ExecError::type_mismatch(
                            "NTILE requires an integer bucket count"
                        ));
                    };
                    out.integer(ntile_bucket(i, total, n)?, true);
                }
            }
        }
        return Ok(());
    }
    if func.is_distribution() {
        let total = rows.len();
        for peer in peers {
            let val = match func {
                WindowFunc::PercentRank => {
                    if total <= 1 {
                        0.0
                    } else {
                        (peer.start as f64) / ((total - 1) as f64)
                    }
                }
                WindowFunc::CumeDist => (peer.end as f64) / (total as f64),
                _ => unreachable!(),
            };
            for _ in peer.clone() {
                out.float(val, true);
            }
        }
        return Ok(());
    }
    let mut bounds = FrameBounds::default();
    let mut frame = |i, peer: &std::ops::Range<usize>| {
        bounds.get(w.expr, i, peer, &(0..rows.len()), |_, at| {
            Ok(ordering[0].get_scalar(rows[at] as usize))
        })
    };
    if matches!(
        func,
        WindowFunc::FirstValue | WindowFunc::LastValue | WindowFunc::NthValue
    ) {
        let values = w.values.as_ref().unwrap();
        let nth_arg = w.offsets.as_ref();
        let resolve_nth = |row_idx: usize| -> exn::Result<Option<usize>, ExecError> {
            match nth_arg.unwrap().get_scalar(row_idx) {
                ScalarValue::Null(_) => Ok(None),
                ScalarValue::Int64(n) if n <= 0 => {
                    exn::bail!(ExecError::invalid_sql("NTH_VALUE index must be positive"))
                }
                ScalarValue::Int64(n) => Ok(usize::try_from(n - 1).ok()),
                other => match other.as_integer() {
                    Some(n) if n <= 0 => {
                        exn::bail!(ExecError::invalid_sql("NTH_VALUE index must be positive"))
                    }
                    Some(n) => Ok(usize::try_from(n - 1).ok()),
                    None => exn::bail!(ExecError::type_mismatch(
                        "NTH_VALUE index must be an integer"
                    )),
                },
            }
        };
        if w.expr.ignore_nulls {
            let non_nulls: Vec<usize> = (0..rows.len())
                .filter(|&j| !values.is_null(rows[j] as usize))
                .collect();
            let mut nn_lo = 0usize;
            let mut nn_hi = 0usize;
            let mut prev_a = 0usize;
            let mut prev_b = 0usize;
            for peer in peers {
                for i in peer.clone() {
                    let (a, b) = frame(i, peer)?;
                    if a < prev_a {
                        nn_lo = non_nulls.partition_point(|&p| p < a);
                    } else {
                        while nn_lo < non_nulls.len() && non_nulls[nn_lo] < a {
                            nn_lo += 1;
                        }
                    }
                    if b < prev_b {
                        nn_hi = non_nulls.partition_point(|&p| p < b).max(nn_lo);
                    } else {
                        if nn_hi < nn_lo {
                            nn_hi = nn_lo;
                        }
                        while nn_hi < non_nulls.len() && non_nulls[nn_hi] < b {
                            nn_hi += 1;
                        }
                    }
                    prev_a = a;
                    prev_b = b;
                    let row = match func {
                        WindowFunc::FirstValue => {
                            (nn_lo < nn_hi).then(|| rows[non_nulls[nn_lo]] as usize)
                        }
                        WindowFunc::LastValue => {
                            (nn_lo < nn_hi).then(|| rows[non_nulls[nn_hi - 1]] as usize)
                        }
                        WindowFunc::NthValue => match resolve_nth(rows[i] as usize)? {
                            Some(off) => nn_lo
                                .checked_add(off)
                                .filter(|&idx| idx < nn_hi)
                                .map(|idx| rows[non_nulls[idx]] as usize),
                            None => None,
                        },
                        _ => unreachable!(),
                    };
                    out.gather(values, row);
                }
            }
        } else {
            for peer in peers {
                for i in peer.clone() {
                    let (a, b) = frame(i, peer)?;
                    let row = match func {
                        WindowFunc::FirstValue => (a < b).then(|| rows[a] as usize),
                        WindowFunc::LastValue => (a < b).then(|| rows[b - 1] as usize),
                        WindowFunc::NthValue => match resolve_nth(rows[i] as usize)? {
                            Some(off) => a
                                .checked_add(off)
                                .filter(|&pos| pos < b)
                                .map(|pos| rows[pos] as usize),
                            None => None,
                        },
                        _ => unreachable!(),
                    };
                    out.gather(values, row);
                }
            }
        }
        return Ok(());
    }
    let spec = w.aggregate.as_ref().unwrap();
    let vals = w.values.as_ref();
    if spec.input_type == DataType::Null && func != WindowFunc::Count {
        for _ in rows {
            out.scalar(ScalarValue::Null(spec.output_type.clone()))?;
        }
        return Ok(());
    }
    let numeric = spec.input_type.is_numeric();
    let (mut start, mut end) = (0, 0);
    let mut acc = SlidingNumericAcc::default();
    let mut slot = AggSlot::new(spec);
    let mut extremum = std::collections::VecDeque::<usize>::new();
    let mut extremum_tree: Option<ExtremumSegmentTree> = None;
    let mut float_tree: Option<SlidingSegmentTree> = None;
    let mut seg_tree: Option<SlidingSegmentTree> = None;
    let mut tree_memory = MemoryReservation::new(out.value_memory.pool().cloned(), "WindowMoments");
    let mut seg_tree_tried = false;
    let compare_extremum = matches!(func, WindowFunc::Min | WindowFunc::Max).then(|| {
        crate::operators::ordering::column_comparator(
            vals.expect("extremum input"),
            func == WindowFunc::Max,
            true,
        )
    });
    let valid = |r| {
        w.selected.as_ref().is_none_or(|mask| mask.is_selected(r))
            && (vals.is_none() || spec.input_type != DataType::Null)
            && vals.and_then(FlatVector::nulls).is_none_or(|b| b.is_set(r))
    };
    for peer in peers {
        for i in peer.clone() {
            let (a, b) = frame(i, peer)?;
            let regressed = a < start || b < end;
            if let Some(compare) = &compare_extremum {
                let winner = if let Some(tree) = &extremum_tree {
                    tree.query(a, b, compare)
                } else if regressed && rows.len() >= 64 {
                    let tree = ExtremumSegmentTree::build(rows, valid, compare);
                    let w_row = tree.query(a, b, compare);
                    extremum_tree = Some(tree);
                    w_row
                } else {
                    if regressed {
                        extremum.clear();
                        end = a;
                    }
                    while extremum.front().is_some_and(|p| *p < a) {
                        extremum.pop_front();
                    }
                    for j in end.max(a)..b {
                        let r = rows[j] as usize;
                        if !valid(r) {
                            continue;
                        }
                        while extremum
                            .back()
                            .is_some_and(|p| compare(rows[*p] as usize, r).is_lt())
                        {
                            extremum.pop_back();
                        }
                        extremum.push_back(j);
                    }
                    extremum.front().map(|&p| rows[p])
                };
                let Output::Winners(indices) = &mut out.values else {
                    unreachable!()
                };
                indices.push(winner.unwrap_or(0));
                out.present(winner.is_some());
            } else if func == WindowFunc::Count
                || numeric && matches!(func, WindowFunc::Sum | WindowFunc::Avg)
            {
                let is_float_sum_avg =
                    spec.input_type.is_float() && matches!(func, WindowFunc::Sum | WindowFunc::Avg);
                if is_float_sum_avg && let Some(tree) = &float_tree {
                    out.scalar(tree.query_scalar(a, b, spec)?)?;
                } else if is_float_sum_avg
                    && regressed
                    && rows.len() >= 64
                    && let Some(vals_ref) = vals
                    && let Some(tree) =
                        SlidingSegmentTree::try_new(spec, vals_ref, rows, w.selected.as_ref())
                {
                    out.scalar(tree.query_scalar(a, b, spec)?)?;
                    float_tree = Some(tree);
                } else {
                    if regressed {
                        acc = SlidingNumericAcc::default();
                        start = a;
                        end = a;
                    }
                    for &r in &rows[start..a.min(end)] {
                        let r = r as usize;
                        if valid(r) {
                            acc.add_flat(func, vals, r, -1);
                        }
                    }
                    for &r in &rows[end.max(a)..b] {
                        let r = r as usize;
                        if valid(r) {
                            acc.add_flat(func, vals, r, 1);
                        }
                    }
                    out.scalar(acc.finalize_scalar(func, &spec.input_type, &spec.output_type)?)?;
                }
            } else {
                let needs_reset = start != a || b < end;
                if seg_tree.is_none() && !seg_tree_tried && needs_reset {
                    seg_tree_tried = true;
                    if let Some(vals_ref) = vals {
                        if spec.func.uses_moments() {
                            tree_memory.try_grow(
                                rows.len()
                                    .next_power_of_two()
                                    .saturating_mul(2 * size_of::<MomentsNode>()),
                            )?;
                        }
                        seg_tree =
                            SlidingSegmentTree::try_new(spec, vals_ref, rows, w.selected.as_ref());
                    }
                }
                if let Some(tree) = &seg_tree {
                    out.scalar(tree.query_scalar(a, b, spec)?)?;
                } else {
                    if needs_reset {
                        slot = AggSlot::new(spec);
                        end = a;
                    }
                    let selected = |r: usize| w.selected.as_ref().is_none_or(|m| m.is_selected(r));
                    for &r in &rows[end.max(a)..b] {
                        if selected(r as usize) {
                            slot.add_scalar(&vals.unwrap().get_scalar(r as usize));
                        }
                    }
                    out.scalar(slot.finalize(&spec.output_type)?)?;
                }
            }
            start = a;
            end = b;
        }
    }
    Ok(())
}

// =============================================================================
// Columnar Sliding Window Segment Tree (O(N) build, O(log W) range query)
// =============================================================================

/// Iterative bottom-up segment tree for `MIN`/`MAX` over arbitrary types when frame endpoints
/// regress (for example, non-monotonic calendar-month `INTERVAL` `RANGE` frames).
struct ExtremumSegmentTree {
    size: usize,
    nodes: Vec<Option<u32>>,
}

impl ExtremumSegmentTree {
    fn build(
        rows: &[u32],
        valid: impl Fn(usize) -> bool,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Self {
        let n = rows.len();
        let size = n.next_power_of_two().max(1);
        let mut nodes = vec![None; size * 2];
        for (i, &r) in rows.iter().enumerate() {
            if valid(r as usize) {
                nodes[size + i] = Some(r);
            }
        }
        for i in (1..size).rev() {
            nodes[i] = Self::combine(nodes[i * 2], nodes[i * 2 + 1], compare);
        }
        Self { size, nodes }
    }

    #[inline]
    fn combine(
        left: Option<u32>,
        right: Option<u32>,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Option<u32> {
        match (left, right) {
            (None, r) => r,
            (l, None) => l,
            (Some(a), Some(b)) => {
                // `compare` orders the desired extremum strictly greater (matching `extremum`
                // deque convention where `compare(prev, cur).is_lt()` means `cur` beats `prev`).
                if compare(a as usize, b as usize).is_lt() {
                    Some(b)
                } else {
                    Some(a)
                }
            }
        }
    }

    fn query(
        &self,
        a: usize,
        b: usize,
        compare: &crate::operators::ordering::Compare<'_>,
    ) -> Option<u32> {
        if a >= b {
            return None;
        }
        let mut l = a + self.size;
        let mut r = b + self.size;
        let mut acc_l = None;
        let mut acc_r = None;
        while l < r {
            if (l & 1) == 1 {
                acc_l = Self::combine(acc_l, self.nodes[l], compare);
                l += 1;
            }
            if (r & 1) == 1 {
                r -= 1;
                acc_r = Self::combine(self.nodes[r], acc_r, compare);
            }
            l >>= 1;
            r >>= 1;
        }
        Self::combine(acc_l, acc_r, compare)
    }
}

/// Central sums for a window segment.
#[derive(Clone, Copy, Default)]
struct MomentsNode {
    count: u64,
    mean: f64,
    m2: f64,
    higher: HigherMoments,
}

impl MomentsNode {
    #[inline]
    fn single(x: f64) -> Self {
        Self {
            count: 1,
            mean: if x.is_finite() { x + 0.0 } else { x },
            higher: HigherMoments::default(),
            m2: if x.is_finite() { 0.0 } else { f64::NAN },
        }
    }

    #[inline]
    fn combine(a: Self, b: Self) -> Self {
        if a.count == 0 {
            return b;
        }
        if b.count == 0 {
            return a;
        }
        let total = a.count + b.count;
        let delta = b.mean - a.mean;
        let right = b.count as f64 / total as f64;
        let weight = a.count as f64 * right;
        let prod = (delta * weight) * delta;
        Self {
            count: total,
            mean: a.mean + delta * right,
            m2: a.m2 + b.m2 + prod,
            higher: a
                .higher
                .combine(b.higher, (a.count, a.m2), (b.count, b.m2), delta),
        }
    }
}

/// Associative float-sum node (never subtracts, preserving exact frame values).
#[derive(Clone, Copy, Default)]
struct FloatSumNode {
    count: u64,
    sum: f64,
}

impl FloatSumNode {
    #[inline]
    fn combine(a: Self, b: Self) -> Self {
        if a.count == 0 {
            b
        } else if b.count == 0 {
            a
        } else {
            Self {
                count: a.count + b.count,
                sum: a.sum + b.sum,
            }
        }
    }
}

#[derive(Clone, Copy)]
enum BitOp {
    And,
    Or,
    Xor,
}

#[derive(Clone, Copy, Default)]
struct BitNode {
    present: bool,
    bits: u128,
}

impl BitNode {
    #[inline]
    fn combine(a: Self, b: Self, op: BitOp) -> Self {
        if !a.present {
            return b;
        }
        if !b.present {
            return a;
        }
        let bits = match op {
            BitOp::And => a.bits & b.bits,
            BitOp::Or => a.bits | b.bits,
            BitOp::Xor => a.bits ^ b.bits,
        };
        Self {
            present: true,
            bits,
        }
    }
}

enum SegTreeStorage {
    Bit {
        op: BitOp,
        nodes: Vec<BitNode>,
    },
    /// Tri-state byte: `0 = empty`, `1 = false`, `2 = true`.
    Bool {
        is_and: bool,
        nodes: Vec<u8>,
    },
    Moments {
        nodes: Vec<MomentsNode>,
        scale: i8,
    },
    FloatSum(Vec<FloatSumNode>),
}

/// Columnar iterative segment tree for non-invertible associative/combinable sliding window
/// aggregates (`BIT_AND`, `BIT_OR`, `BIT_XOR`, `BOOL_AND`, `BOOL_OR`, `STDDEV_*`, `VAR_*`,
/// and non-monotonic float `SUM`/`AVG`). Builds in `O(N)` directly from a [`FlatVector`] with
/// zero `get_scalar` boxing and answers arbitrary `[a, b)` frames in `O(log W)`.
pub struct SlidingSegmentTree {
    size: usize,
    storage: SegTreeStorage,
}

impl SlidingSegmentTree {
    pub fn try_new(
        spec: &AggSpec,
        vals: &FlatVector,
        rows: &[u32],
        selected: Option<&SelectivityVector>,
    ) -> Option<Self> {
        use goose_ir::AggFunc;
        let n = rows.len();
        let size = n.next_power_of_two().max(1);
        let nulls = vals.nulls();
        let is_valid = |r: usize| {
            selected.is_none_or(|m| m.is_selected(r)) && nulls.is_none_or(|bm| bm.is_set(r))
        };

        let storage = match spec.func {
            AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => {
                let op = match spec.func {
                    AggFunc::BitAndAgg => BitOp::And,
                    AggFunc::BitOrAgg => BitOp::Or,
                    AggFunc::BitXorAgg => BitOp::Xor,
                    _ => unreachable!(),
                };
                let mut nodes = vec![BitNode::default(); size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if !is_valid(r) {
                        continue;
                    }
                    let bits = match vals {
                        FlatVector::Int8 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int16 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int32 { values, .. } => values[r] as i128 as u128,
                        FlatVector::Int64 { values, .. } => values[r] as i128 as u128,
                        FlatVector::UInt8 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt16 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt32 { values, .. } => u128::from(values[r]),
                        FlatVector::UInt64 { values, .. } => u128::from(values[r]),
                        _ => return None,
                    };
                    nodes[size + i] = BitNode {
                        present: true,
                        bits,
                    };
                }
                for i in (1..size).rev() {
                    nodes[i] = BitNode::combine(nodes[i * 2], nodes[i * 2 + 1], op);
                }
                SegTreeStorage::Bit { op, nodes }
            }
            AggFunc::BoolAnd | AggFunc::BoolOr => {
                let FlatVector::Boolean { values, .. } = vals else {
                    return None;
                };
                let is_and = spec.func == AggFunc::BoolAnd;
                let mut nodes = vec![0u8; size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if is_valid(r) {
                        nodes[size + i] = if values.is_set(r) { 2 } else { 1 };
                    }
                }
                for i in (1..size).rev() {
                    nodes[i] = combine_bool_node(nodes[i * 2], nodes[i * 2 + 1], is_and);
                }
                SegTreeStorage::Bool { is_and, nodes }
            }
            AggFunc::StddevPop
            | AggFunc::StddevSamp
            | AggFunc::StddevSampCentered
            | AggFunc::VarPop
            | AggFunc::VarSamp
            | AggFunc::SkewnessPop
            | AggFunc::SkewnessSamp
            | AggFunc::KurtosisPop
            | AggFunc::KurtosisSamp => {
                // Exact `i128` origin-centering preserves full 53-bit significand precision for
                // large `Int64`/`UInt64`/`Decimal128` inputs (e.g. `2^53 + {0, 1, 2}` or
                // `Decimal(38, 0)` around `10^20`). When the partition span exceeds `2^53`,
                // fall back to exact `AggSlot`.
                const EXACT_F64_INT_LIMIT: u128 = 1u128 << 53;
                let mut nodes = vec![MomentsNode::default(); size * 2];
                let scale = match vals {
                    FlatVector::Decimal128 { scale, .. } => *scale,
                    _ => 0,
                };
                match vals {
                    FlatVector::Int64 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = i128::from(values[r]);
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    FlatVector::UInt64 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = i128::from(values[r]);
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    FlatVector::Decimal128 { values, .. } => {
                        let mut origin: Option<i128> = None;
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let v = values[r];
                            let base = *origin.get_or_insert(v);
                            let diff = v.checked_sub(base)?;
                            if diff.unsigned_abs() > EXACT_F64_INT_LIMIT {
                                return None;
                            }
                            nodes[size + i] = MomentsNode::single(diff as f64);
                        }
                    }
                    _ => {
                        for (i, &row) in rows.iter().enumerate() {
                            let r = row as usize;
                            if !is_valid(r) {
                                continue;
                            }
                            let x = flat_value_as_f64(vals, r)?;
                            nodes[size + i] = MomentsNode::single(x);
                        }
                    }
                }
                for i in (1..size).rev() {
                    nodes[i] = MomentsNode::combine(nodes[i * 2], nodes[i * 2 + 1]);
                }
                SegTreeStorage::Moments { nodes, scale }
            }
            AggFunc::Sum | AggFunc::Avg if spec.input_type.is_float() => {
                let mut nodes = vec![FloatSumNode::default(); size * 2];
                for (i, &row) in rows.iter().enumerate() {
                    let r = row as usize;
                    if !is_valid(r) {
                        continue;
                    }
                    let x = flat_value_as_f64(vals, r)?;
                    nodes[size + i] = FloatSumNode { count: 1, sum: x };
                }
                for i in (1..size).rev() {
                    nodes[i] = FloatSumNode::combine(nodes[i * 2], nodes[i * 2 + 1]);
                }
                SegTreeStorage::FloatSum(nodes)
            }
            _ => return None,
        };
        Some(Self { size, storage })
    }

    pub fn query_scalar(
        &self,
        a: usize,
        b: usize,
        spec: &AggSpec,
    ) -> exn::Result<ScalarValue, ExecError> {
        use goose_ir::AggFunc;
        if a >= b {
            return Ok(ScalarValue::Null(spec.output_type.clone()));
        }
        let mut l = a + self.size;
        let mut r = b + self.size;
        match &self.storage {
            SegTreeStorage::Bit { op, nodes } => {
                let mut acc_l = BitNode::default();
                let mut acc_r = BitNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = BitNode::combine(acc_l, nodes[l], *op);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = BitNode::combine(nodes[r], acc_r, *op);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = BitNode::combine(acc_l, acc_r, *op);
                if !res.present {
                    return Ok(ScalarValue::Null(spec.output_type.clone()));
                }
                Ok(match spec.output_type {
                    DataType::Int8 => ScalarValue::Int8(res.bits as i8),
                    DataType::Int16 => ScalarValue::Int16(res.bits as i16),
                    DataType::Int32 => ScalarValue::Int32(res.bits as i32),
                    DataType::Int64 => ScalarValue::Int64(res.bits as i64),
                    DataType::UInt8 => ScalarValue::UInt8(res.bits as u8),
                    DataType::UInt16 => ScalarValue::UInt16(res.bits as u16),
                    DataType::UInt32 => ScalarValue::UInt32(res.bits as u32),
                    DataType::UInt64 => ScalarValue::UInt64(res.bits as u64),
                    _ => {
                        exn::bail!(ExecError::type_mismatch(
                            "Unsupported bitwise window output type"
                        ))
                    }
                })
            }
            SegTreeStorage::Bool { is_and, nodes } => {
                let mut acc_l = 0u8;
                let mut acc_r = 0u8;
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = combine_bool_node(acc_l, nodes[l], *is_and);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = combine_bool_node(nodes[r], acc_r, *is_and);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = combine_bool_node(acc_l, acc_r, *is_and);
                Ok(match res {
                    0 => ScalarValue::Null(DataType::Boolean),
                    1 => ScalarValue::Boolean(false),
                    _ => ScalarValue::Boolean(true),
                })
            }
            SegTreeStorage::Moments { nodes, scale } => {
                let mut acc_l = MomentsNode::default();
                let mut acc_r = MomentsNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = MomentsNode::combine(acc_l, nodes[l]);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = MomentsNode::combine(nodes[r], acc_r);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = MomentsNode::combine(acc_l, acc_r);
                let factor = if *scale == 0 {
                    1.0
                } else {
                    10f64.powi(i32::from(*scale))
                };
                let out = match spec.func {
                    f if f.uses_higher_moments() => res.higher.finish(f, res.count, res.m2),
                    AggFunc::VarPop => (res.count >= 1)
                        .then(|| clamp_nonneg(res.m2 / res.count as f64) / (factor * factor)),
                    AggFunc::VarSamp => (res.count >= 2)
                        .then(|| clamp_nonneg(res.m2 / (res.count - 1) as f64) / (factor * factor)),
                    AggFunc::StddevPop => (res.count >= 1)
                        .then(|| clamp_nonneg(res.m2 / res.count as f64).sqrt() / factor),
                    AggFunc::StddevSamp | AggFunc::StddevSampCentered => (res.count >= 2)
                        .then(|| clamp_nonneg(res.m2 / (res.count - 1) as f64).sqrt() / factor),
                    _ => None,
                };
                Ok(out.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64))
            }
            SegTreeStorage::FloatSum(nodes) => {
                let mut acc_l = FloatSumNode::default();
                let mut acc_r = FloatSumNode::default();
                while l < r {
                    if (l & 1) == 1 {
                        acc_l = FloatSumNode::combine(acc_l, nodes[l]);
                        l += 1;
                    }
                    if (r & 1) == 1 {
                        r -= 1;
                        acc_r = FloatSumNode::combine(nodes[r], acc_r);
                    }
                    l >>= 1;
                    r >>= 1;
                }
                let res = FloatSumNode::combine(acc_l, acc_r);
                if res.count == 0 {
                    return Ok(ScalarValue::Null(spec.output_type.clone()));
                }
                let val = if spec.func == AggFunc::Avg {
                    res.sum / res.count as f64
                } else {
                    res.sum
                };
                Ok(ScalarValue::Float64(val))
            }
        }
    }
}

#[inline]
fn combine_bool_node(a: u8, b: u8, is_and: bool) -> u8 {
    if a == 0 {
        return b;
    }
    if b == 0 {
        return a;
    }
    if is_and { a.min(b) } else { a.max(b) }
}

#[inline]
fn clamp_nonneg(v: f64) -> f64 {
    if v <= 0.0 { 0.0 } else { v }
}

#[inline]
fn flat_value_as_f64(vals: &FlatVector, r: usize) -> Option<f64> {
    Some(match vals {
        FlatVector::Int8 { values, .. } => f64::from(values[r]),
        FlatVector::Int16 { values, .. } => f64::from(values[r]),
        FlatVector::Int32 { values, .. } => f64::from(values[r]),
        FlatVector::Int64 { values, .. } => values[r] as f64,
        FlatVector::UInt8 { values, .. } => f64::from(values[r]),
        FlatVector::UInt16 { values, .. } => f64::from(values[r]),
        FlatVector::UInt32 { values, .. } => f64::from(values[r]),
        FlatVector::UInt64 { values, .. } => values[r] as f64,
        FlatVector::Float32 { values, .. } => f64::from(values[r]),
        FlatVector::Float64 { values, .. } => values[r],
        FlatVector::Decimal128 { values, scale, .. } => {
            values[r] as f64 / 10f64.powi(i32::from(*scale))
        }
        _ => return None,
    })
}

fn offset_values(
    w: &PreparedWindow,
    batch: &RowVector,
    rows: &[u32],
    out: &mut Column,
) -> exn::Result<(), ExecError> {
    let source = w.values.as_ref().unwrap();
    let (non_nulls, prefix_non_null) = if w.expr.ignore_nulls {
        let mut nn = Vec::new();
        let mut prefix = Vec::with_capacity(rows.len() + 1);
        prefix.push(0usize);
        for (i, &r) in rows.iter().enumerate() {
            if !source.is_null(r as usize) {
                nn.push(i);
            }
            prefix.push(nn.len());
        }
        (Some(nn), Some(prefix))
    } else {
        (None, None)
    };
    let target = |i, row| -> exn::Result<OffsetTarget, ExecError> {
        let raw_offset = w.offsets.as_ref().map(|v| v.get_scalar(row));
        if !w.expr.ignore_nulls {
            return resolve_offset_target(w.expr.func, raw_offset, i, rows.len());
        }
        let step = match raw_offset {
            None => 1usize,
            Some(ScalarValue::Null(_)) => return Ok(OffsetTarget::Null),
            Some(v) => {
                let Some(n) = v.as_integer() else {
                    exn::bail!(ExecError::type_mismatch("Window offset must be an integer"));
                };
                if n < 0 {
                    exn::bail!(ExecError::invalid_sql("Window offset must be non-negative"));
                }
                match usize::try_from(n) {
                    Ok(k) => k,
                    Err(_) => return Ok(OffsetTarget::OutOfBounds),
                }
            }
        };
        if step == 0 {
            return Ok(OffsetTarget::InBounds(i));
        }
        let nn = non_nulls.as_ref().unwrap();
        let prefix = prefix_non_null.as_ref().unwrap();
        let found = if w.expr.func == WindowFunc::Lag {
            prefix[i].checked_sub(step).map(|idx| nn[idx])
        } else {
            prefix[i + 1]
                .checked_add(step - 1)
                .and_then(|idx| nn.get(idx).copied())
        };
        Ok(found.map_or(OffsetTarget::OutOfBounds, OffsetTarget::InBounds))
    };
    if let Some(default) = w.expr.args.get(2) {
        let mut misses = Vec::new();
        let mut lookup = Vec::with_capacity(rows.len());
        for (i, &r) in rows.iter().enumerate() {
            let value = target(i, r as usize)?;
            if matches!(value, OffsetTarget::OutOfBounds) {
                misses.push(r);
            }
            lookup.push(value);
        }
        let fallback = if misses.is_empty() {
            None
        } else {
            Some(crate::expr_eval::eval_on_rows(default, batch, &misses)?)
        };
        let mut missed = 0;
        // Gather runs of hits directly into the final column. Defaults are still
        // evaluated only on the missed rows, in their original order.
        for run in lookup.chunk_by(|a, b| {
            matches!(
                (a, b),
                (OffsetTarget::InBounds(_), OffsetTarget::InBounds(_))
            )
        }) {
            if matches!(run[0], OffsetTarget::InBounds(_))
                && let Output::Values(values) = &mut out.values
            {
                let indices = run.iter().map(|target| {
                    let OffsetTarget::InBounds(at) = *target else {
                        unreachable!()
                    };
                    rows[at] as usize
                });
                // Preserve the value reservation, including repeated references
                // to the same variable-width payload, before growing the builder.
                let bytes = indices.clone().fold(0usize, |total, r| {
                    let len = match source {
                        _ if source.is_null(r) => 0,
                        FlatVector::Utf8 { views, .. } => views[r].len as usize,
                        FlatVector::Binary { views, .. } => views[r].0.len as usize,
                        FlatVector::Variant { slices, .. } => slices[r].len as usize,
                        _ => 0,
                    };
                    total.saturating_add(size_of::<ScalarValue>() + len)
                });
                out.value_memory.try_grow(bytes.saturating_mul(2))?;
                values
                    .append_rows(source, indices)
                    .map_err(ExecError::from_vector)?;
                continue;
            }
            for &value in run {
                let v = match value {
                    OffsetTarget::InBounds(at) => source.get_scalar(rows[at] as usize),
                    OffsetTarget::OutOfBounds => {
                        let value = fallback.as_ref().unwrap().get_scalar(missed);
                        missed += 1;
                        value
                    }
                    OffsetTarget::Null => ScalarValue::Null(w.expr.get_type()),
                };
                out.scalar(v)?;
            }
        }
    } else {
        for (i, &r) in rows.iter().enumerate() {
            let row = match target(i, r as usize)? {
                OffsetTarget::InBounds(at) => Some(rows[at] as usize),
                _ => None,
            };
            out.gather(source, row);
        }
    }
    Ok(())
}
