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

//! Row-at-a-time aggregate state used by window frames, empty ROLLUP groups and
//! aggregates without a columnar accumulator.

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableSet;

use super::AggSpec;
use super::scalar_as_f64;
use super::scalar_as_i64;
use super::scalar_heap_bytes;
use super::signed_sum_scalar;
use crate::error::ExecError;
use crate::operators::hash_agg::extended;
use crate::operators::hash_agg::numeric::WideDecimal;
use crate::operators::hash_agg::numeric::add_variance;
use crate::operators::hash_agg::numeric::merge_variance;

/// Exact coefficient sum and count for a decimal average.
#[derive(Clone, Debug)]
pub struct DecimalAverage {
    pub total: WideDecimal,
    pub count: u64,
    pub scale: i8,
}

impl DecimalAverage {
    pub fn add(&mut self, coefficient: i128) {
        self.total.add(coefficient);
        self.count += 1;
    }

    pub fn merge(&mut self, total: WideDecimal, count: u64) {
        self.total.merge(total);
        self.count += count;
    }

    pub fn finish(&self) -> ScalarValue {
        self.value()
            .map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64)
    }

    /// Single-rounded average of a nonempty integer group.
    #[inline]
    pub fn int_value(sum: i128, count: u64) -> f64 {
        let magnitude = sum.unsigned_abs();
        if magnitude <= (1u128 << f64::MANTISSA_DIGITS) && count <= (1u64 << f64::MANTISSA_DIGITS) {
            return sum as f64 / count as f64;
        }
        let count = u128::from(count);
        let value = Self::rounded_magnitude(magnitude / count, magnitude % count, count, 1);
        if sum < 0 { -value } else { value }
    }

    pub fn value(&self) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        // Divide the two radix limbs by count, retaining the fractional
        // coefficient. The carried remainder times 10^19 fits in u128.
        let (low, high) = self.total.parts();
        let negative = low < 0 || high < 0;
        let count = u128::from(self.count);
        let radix = WideDecimal::RADIX;
        let high = high.unsigned_abs();
        let tail = (high % count) * radix + low.unsigned_abs();
        let whole = (high / count) * radix + tail / count;
        let fraction = tail % count;
        if fraction == 0 {
            let coefficient = whole as i128;
            return Some(goose_ir::decimal::to_f64(
                if negative { -coefficient } else { coefficient },
                self.scale,
            ));
        }

        let scale = 10u128.pow(self.scale as u32);
        let value = Self::rounded_magnitude(whole, fraction, count, scale);
        Some(if negative { -value } else { value })
    }

    // Binary long division with the remainder stored as two digits,
    // (rest + fraction / count) / scale. Each digit fits even doubled.
    fn rounded_magnitude(whole: u128, mut fraction: u128, count: u128, scale: u128) -> f64 {
        let mut bits = whole / scale;
        let mut rest = whole % scale;
        if rest == 0 && fraction == 0 {
            return bits as f64;
        }
        let mut shift = 0;
        while bits < 1 << (f64::MANTISSA_DIGITS + 1) {
            fraction *= 2;
            rest = rest * 2 + u128::from(fraction >= count);
            if fraction >= count {
                fraction -= count;
            }
            bits = bits * 2 + u128::from(rest >= scale);
            if rest >= scale {
                rest -= scale;
            }
            shift += 1;
        }
        // Keep a guard bit and a sticky bit so the integer conversion rounds
        // ties to even exactly once. Scaling by a power of two is exact.
        bits |= u128::from(rest != 0 || fraction != 0);
        bits as f64 * 2f64.powi(-shift)
    }
}

/// A DISTINCT set with the heap bytes its entries own. Entries are only ever
/// added, so the total stays exact without walking the set to measure it.
#[derive(Clone, Debug)]
pub struct SeenSet<T> {
    entries: TableSet<T>,
    heap: usize,
}

impl<T> Default for SeenSet<T> {
    fn default() -> Self {
        Self {
            entries: TableSet::default(),
            heap: 0,
        }
    }
}

impl<T: std::hash::Hash + Eq> SeenSet<T> {
    /// Adds `entry`, which owns `heap` bytes outside the table, if it is new.
    pub fn insert(&mut self, entry: T, heap: usize) -> bool {
        let added = self.entries.insert(entry);
        if added {
            self.heap = self.heap.saturating_add(heap);
        }
        added
    }

    pub fn contains(&self, entry: &T) -> bool {
        self.entries.contains(entry)
    }

    fn iter(&self) -> impl Iterator<Item = &T> {
        self.entries.iter()
    }

    /// Table capacity at `slot` bytes per entry plus the entries' heap bytes.
    pub fn bytes(&self, slot: usize) -> usize {
        self.entries
            .capacity()
            .saturating_mul(slot)
            .saturating_add(self.heap)
    }
}

impl SeenSet<ScalarValue> {
    fn insert_value(&mut self, value: &ScalarValue) -> bool {
        let value = value.clone();
        let heap = scalar_heap_bytes(&value);
        self.insert(value, heap)
    }
}

impl SeenSet<Box<[ScalarValue]>> {
    fn insert_row(&mut self, row: Box<[ScalarValue]>) -> bool {
        let heap = row.iter().fold(0usize, |acc, v| {
            acc.saturating_add(std::mem::size_of::<ScalarValue>())
                .saturating_add(scalar_heap_bytes(v))
        });
        self.insert(row, heap)
    }
}

fn replay_distinct_row(inner: &mut AggSlot, row: &[ScalarValue], has_extra: bool) {
    let extra = has_extra.then(|| row.get(1).cloned()).flatten();
    let keys = usize::from(extra.is_some()) + 1;
    inner.add_row(
        row[0].clone(),
        extra,
        row.get(keys..).unwrap_or(&[]).to_vec(),
    );
}

#[derive(Clone, Debug)]
pub enum AggSlot {
    Count(u64),
    CountDistinct(SeenSet<ScalarValue>),
    Distinct {
        seen: SeenSet<ScalarValue>,
        inner: Box<AggSlot>,
    },
    /// DISTINCT over the argument tuple `[value, extra?, sort keys...]`. Every sort key
    /// is itself an argument, so the tuple has the same distinct rows as the arguments.
    DistinctRows {
        seen: SeenSet<Box<[ScalarValue]>>,
        inner: Box<AggSlot>,
        has_extra: bool,
    },

    SumU64 {
        sum: u128,
        has_val: bool,
    },
    SumI64 {
        sum: i128,
        has_val: bool,
    },
    SumF64 {
        sum: f64,
        has_val: bool,
    },
    DecimalSum {
        sum: WideDecimal,
        seen: bool,
    },

    IntAvg {
        sum: i128,
        count: u64,
    },
    Avg {
        sum: f64,
        count: u64,
    },
    DecimalAvg(DecimalAverage),
    Stddev {
        n: u64,
        mean: f64,
        m2: f64,
    },

    MinMaxScalar {
        val: Option<ScalarValue>,
        is_min: bool,
        dt: DataType,
    },

    Extended(Box<extended::ExtendedAgg>),
}

impl AggSlot {
    pub fn new(spec: &AggSpec) -> Self {
        if spec.distinct && spec.func != AggFunc::Count {
            let inner = Box::new(Self::new(&spec.after_dedup()));
            let has_row_extra = spec.extra_arg.is_some() && !spec.capabilities().config_extra_arg;
            if has_row_extra || !spec.ordering().is_empty() {
                return Self::DistinctRows {
                    seen: SeenSet::default(),
                    inner,
                    has_extra: has_row_extra,
                };
            }
            return Self::Distinct {
                seen: SeenSet::default(),
                inner,
            };
        }
        match spec.func {
            AggFunc::StddevSamp => Self::Stddev {
                n: 0,
                mean: 0.0,
                m2: 0.0,
            },
            AggFunc::Count if spec.distinct => Self::CountDistinct(SeenSet::default()),
            AggFunc::Count => Self::Count(0),
            AggFunc::Sum => match spec.output_type {
                DataType::UInt64 => Self::SumU64 {
                    sum: 0,
                    has_val: false,
                },
                DataType::Int32 | DataType::Int64 => Self::SumI64 {
                    sum: 0,
                    has_val: false,
                },
                DataType::Decimal(..) => Self::DecimalSum {
                    sum: WideDecimal::default(),
                    seen: false,
                },
                _ => Self::SumF64 {
                    sum: 0.0,
                    has_val: false,
                },
            },
            AggFunc::Avg => match spec.input_type {
                DataType::Decimal(_, scale) => Self::DecimalAvg(DecimalAverage {
                    total: WideDecimal::default(),
                    count: 0,
                    scale,
                }),
                ref dt if AggSpec::is_int_avg_input(dt) => Self::IntAvg { sum: 0, count: 0 },
                _ => Self::Avg { sum: 0.0, count: 0 },
            },
            AggFunc::Min | AggFunc::Max => Self::MinMaxScalar {
                val: None,
                is_min: spec.func == AggFunc::Min,
                dt: spec.output_type.clone(),
            },
            _ => Self::Extended(Box::new(extended::ExtendedAgg::new(spec))),
        }
    }

    /// Constant time: DISTINCT sets carry the heap bytes of their entries.
    #[inline]
    pub fn approx_memory_bytes(&self) -> usize {
        let value_slot = std::mem::size_of::<ScalarValue>().saturating_add(1);
        match self {
            Self::Extended(state) => state.memory_bytes(),
            Self::CountDistinct(seen) => seen.bytes(value_slot),
            Self::Distinct { seen, inner } => seen
                .bytes(value_slot)
                .saturating_add(std::mem::size_of::<AggSlot>())
                .saturating_add(inner.approx_memory_bytes()),
            Self::DistinctRows { seen, inner, .. } => seen
                .bytes(std::mem::size_of::<Box<[ScalarValue]>>().saturating_add(1))
                .saturating_add(std::mem::size_of::<AggSlot>())
                .saturating_add(inner.approx_memory_bytes()),
            Self::MinMaxScalar { val: Some(v), .. } => scalar_heap_bytes(v),
            _ => 0,
        }
    }

    /// Adds one row of an extended aggregate together with its extra argument and the
    /// ORDER BY keys returned by [`AggSpec::ordering`].
    pub(in crate::operators::hash_agg) fn add_row(
        &mut self,
        value: ScalarValue,
        extra: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        match self {
            Self::Extended(state) if keys.is_empty() => state.add(&value, extra.as_ref()),
            Self::Extended(state) => state.add_ordered(value, extra, keys),
            Self::Distinct { seen, inner } => {
                if seen.insert_value(&value) {
                    inner.add_row(value, extra, keys);
                }
            }
            Self::DistinctRows {
                seen,
                inner,
                has_extra,
            } => {
                let extra = extra.filter(|_| *has_extra);
                let row: Box<[ScalarValue]> =
                    std::iter::once(value).chain(extra).chain(keys).collect();
                if !seen.contains(&row) {
                    replay_distinct_row(inner, &row, *has_extra);
                    seen.insert_row(row);
                }
            }
            other => other.add_scalar(&value),
        }
    }

    #[inline]
    pub fn add_scalar(&mut self, sv: &ScalarValue) {
        let keeps_null = match self {
            Self::Extended(_) => true,
            // ARRAY_AGG(DISTINCT x) keeps one NULL like ARRAY_AGG(x) keeps every NULL.
            Self::Distinct { inner, .. } => matches!(**inner, Self::Extended(_)),
            _ => false,
        };
        if sv.is_null() && !keeps_null {
            return;
        }
        match self {
            Self::Extended(state) => state.add(sv, None),
            Self::Distinct { seen, inner } => {
                if seen.insert_value(sv) {
                    inner.add_scalar(sv);
                }
            }
            Self::DistinctRows { .. } => self.add_row(sv.clone(), None, Vec::new()),
            Self::DecimalAvg(avg) => {
                if let ScalarValue::Decimal128(v, ..) = sv {
                    avg.add(*v);
                }
            }
            Self::DecimalSum { sum, seen } => {
                if let ScalarValue::Decimal128(v, ..) = sv {
                    sum.add(*v);
                    *seen = true;
                }
            }
            Self::Stddev { n, mean, m2 } => {
                if let Ok(ScalarValue::Float64(x)) = sv.cast_to(&DataType::Float64) {
                    add_variance(n, mean, m2, x);
                }
            }
            Self::Count(c) => *c += 1,
            Self::CountDistinct(seen) => {
                seen.insert_value(sv);
            }
            Self::MinMaxScalar { val, is_min, .. } => {
                update_minmax_scalar(val, sv, *is_min);
            }
            Self::SumU64 { sum, has_val } => {
                if let Some(v) = sv.as_integer().and_then(|n| u64::try_from(n).ok()) {
                    *sum = sum.saturating_add(u128::from(v));
                    *has_val = true;
                }
            }
            Self::SumI64 { sum, has_val } => {
                if let Some(v) = scalar_as_i64(sv) {
                    *sum = sum.saturating_add(i128::from(v));
                    *has_val = true;
                }
            }
            Self::SumF64 { sum, has_val } => {
                if let Some(v) = scalar_as_f64(sv) {
                    *sum += v;
                    *has_val = true;
                }
            }
            Self::IntAvg { sum, count } => {
                if let Some(v) = sv.as_integer() {
                    *sum = sum.wrapping_add(v);
                    *count += 1;
                }
            }
            Self::Avg { sum, count } => {
                if let Some(v) = scalar_as_f64(sv) {
                    *sum += v;
                    *count += 1;
                }
            }
        }
    }

    pub fn merge(&mut self, other: &AggSlot) {
        match (self, other) {
            (Self::Extended(left), Self::Extended(right)) => left.merge(right),
            (Self::Distinct { seen, inner }, Self::Distinct { seen: other, .. }) => {
                for v in other.iter() {
                    if seen.insert_value(v) {
                        inner.add_scalar(v);
                    }
                }
            }
            (
                Self::DistinctRows {
                    seen,
                    inner,
                    has_extra,
                },
                Self::DistinctRows { seen: other, .. },
            ) => {
                for row in other.iter() {
                    if seen.insert_row(row.clone()) {
                        replay_distinct_row(inner, row, *has_extra);
                    }
                }
            }
            (
                Self::SumU64 { sum, has_val },
                Self::SumU64 {
                    sum: other,
                    has_val: present,
                },
            ) => {
                *sum = sum.saturating_add(*other);
                *has_val |= *present;
            }
            (Self::DecimalAvg(a), Self::DecimalAvg(b)) => a.merge(b.total, b.count),
            (Self::DecimalSum { sum, seen }, Self::DecimalSum { sum: b, seen: hb }) => {
                *seen |= hb;
                sum.merge(*b);
            }
            (
                Self::Stddev { n, mean, m2 },
                Self::Stddev {
                    n: b,
                    mean: bm,
                    m2: bs,
                },
            ) => merge_variance(n, mean, m2, *b, *bm, *bs),
            (Self::Count(a), Self::Count(b)) => *a += *b,
            (Self::CountDistinct(a), Self::CountDistinct(b)) => {
                for item in b.iter() {
                    a.insert_value(item);
                }
            }
            (
                Self::SumI64 {
                    sum: a,
                    has_val: ha,
                },
                Self::SumI64 {
                    sum: b,
                    has_val: hb,
                },
            ) if *hb => {
                *a = a.saturating_add(*b);
                *ha = true;
            }
            (
                Self::SumF64 {
                    sum: a,
                    has_val: ha,
                },
                Self::SumF64 {
                    sum: b,
                    has_val: hb,
                },
            ) if *hb => {
                *a += *b;
                *ha = true;
            }
            (Self::IntAvg { sum: sa, count: ca }, Self::IntAvg { sum: sb, count: cb }) => {
                *sa = sa.wrapping_add(*sb);
                *ca += *cb;
            }
            (Self::Avg { sum: sa, count: ca }, Self::Avg { sum: sb, count: cb }) => {
                *sa += *sb;
                *ca += *cb;
            }
            (
                Self::MinMaxScalar { val: a, is_min, .. },
                Self::MinMaxScalar { val: Some(bv), .. },
            ) => update_minmax_scalar(a, bv, *is_min),
            _ => {}
        }
    }

    pub fn finalize(&self, output_type: &DataType) -> exn::Result<ScalarValue, ExecError> {
        Ok(match self {
            Self::Extended(state) => return state.finish(output_type),
            Self::Distinct { inner, .. } | Self::DistinctRows { inner, .. } => {
                return inner.finalize(output_type);
            }
            Self::DecimalAvg(avg) => avg.finish(),
            Self::DecimalSum { sum, seen } => {
                if !seen {
                    ScalarValue::Null(output_type.clone())
                } else {
                    let DataType::Decimal(p, s) = output_type else {
                        return Err(exn::Exn::new(ExecError::type_mismatch(
                            "Decimal SUM type mismatch",
                        )));
                    };
                    return goose_ir::decimal::checked(sum.sum()?, *p, *s)
                        .map_err(|e| exn::Exn::new(ExecError::from(e)));
                }
            }
            Self::Stddev { n, m2, .. } => {
                if *n < 2 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(
                        crate::operators::hash_agg::numeric::nonnegative_variance(
                            m2 / ((*n - 1) as f64),
                        )
                        .sqrt(),
                    )
                }
            }
            Self::Count(c) => ScalarValue::Int64(*c as i64),
            Self::CountDistinct(s) => ScalarValue::Int64(s.entries.len() as i64),
            Self::SumU64 { sum, has_val } => {
                if *has_val {
                    ScalarValue::UInt64(
                        u64::try_from(*sum)
                            .map_err(|_| ExecError::overflow("Unsigned SUM overflow"))?,
                    )
                } else {
                    ScalarValue::Null(DataType::UInt64)
                }
            }
            Self::SumI64 { sum, has_val } => {
                if *has_val {
                    signed_sum_scalar(*sum, output_type)?
                } else {
                    ScalarValue::Null(output_type.clone())
                }
            }
            Self::SumF64 { sum, has_val } => {
                if *has_val {
                    ScalarValue::Float64(*sum)
                } else {
                    ScalarValue::Null(output_type.clone())
                }
            }
            Self::IntAvg { sum, count } => {
                if *count == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(DecimalAverage::int_value(*sum, *count))
                }
            }
            Self::Avg { sum, count } => {
                if *count == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64(*sum / (*count as f64))
                }
            }
            Self::MinMaxScalar { val, dt, .. } => match val {
                Some(v) => v.clone(),
                None => ScalarValue::Null(dt.clone()),
            },
        })
    }
}

#[inline]
fn update_minmax_scalar(slot: &mut Option<ScalarValue>, sv: &ScalarValue, is_min: bool) {
    if slot
        .as_ref()
        .is_none_or(|prev| if is_min { sv < prev } else { sv > prev })
    {
        *slot = Some(sv.clone());
    }
}
