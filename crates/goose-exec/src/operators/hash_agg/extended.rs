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

use std::collections::BTreeMap;

use datasketches::hll::HllSketch;
use datasketches::hll::HllType;
use datasketches::hll::HllUnion;
use datasketches::tdigest::TDigestMut;
use datasketches::uddsketch::UddSketch;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;
use goose_ir::VariantValue;
use goose_ir::variant::VariantRef;

use crate::error::ExecError;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::filtered::Value;
use crate::operators::hash_agg::moments::Moments;
use crate::operators::hash_agg::ordered::ModeState;
use crate::operators::hash_agg::ordered::OrderedCollection;
use crate::operators::hash_agg::ordered::PercentileDiscState;
use crate::operators::hash_agg::scalar_as_f64;

// The vector format uses 32-bit offsets for variable-width values.
const MAX_VALUE_BYTES: usize = i32::MAX as usize;
const TDIGEST_K: u16 = 200;
// Relative error of APPROX_QUANTILE while a group fits its bucket budget. At this width the
// budget spans 17 orders of magnitude. Wider groups double their bucket width until they fit.
const UDDSKETCH_ALPHA: f64 = 0.01;
const UDDSKETCH_MAX_BUCKETS: u32 = 2048;

#[derive(Clone)]
struct Sketch(HllUnion, u8);

impl std::fmt::Debug for Sketch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Hll").field(&self.0.estimate()).finish()
    }
}

#[derive(Clone)]
struct Digest(TDigestMut);

impl std::fmt::Debug for Digest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TDigest")
            .field(&self.0.total_weight())
            .finish()
    }
}

#[derive(Clone, Debug)]
enum State {
    Moments(Moments),
    Value(Option<ScalarValue>),
    Bitwise(Option<u64>),

    Mode(ModeState),
    PercentileDisc(PercentileDiscState),
    Ordered(Option<(ScalarValue, ScalarValue)>),

    Collection(OrderedCollection),
    String(Option<(String, String)>),
    Array {
        builder: VariantBuilder,
        count: usize,
        encoded: usize,
        ignore_nulls: bool,
        limit: Option<usize>,
    },
    JsonObject {
        entries: BTreeMap<String, VariantValue>,
        heap_bytes: usize,
        ignore_nulls: bool,
    },

    Sketch(Sketch),
    TDigest {
        digest: Digest,
        quantiles: Option<Vec<f64>>,
    },
    UddSketch {
        sketch: UddSketch,
        quantile: Option<f64>,
    },
    Samples {
        samples: Vec<u64>,
        quantile: Option<f64>,
    },
}

#[derive(Clone, Debug)]
pub struct ExtendedAgg {
    func: AggFunc,
    state: State,
    overflow: bool,
}

impl ExtendedAgg {
    pub fn new(spec: &AggSpec) -> Self {
        let state = match spec.func {
            f if f.uses_moments() => State::Moments(Moments::new(f)),
            AggFunc::AnyValue | AggFunc::BoolAnd | AggFunc::BoolOr => State::Value(None),
            AggFunc::ArgMin | AggFunc::ArgMax => State::Ordered(None),
            AggFunc::Mode if spec.order_by.len() == 1 => {
                State::Mode(ModeState::new(&spec.input_type, spec.order_by[0].clone()))
            }
            AggFunc::PercentileDisc if spec.order_by.len() == 1 => {
                State::PercentileDisc(PercentileDiscState::new(
                    &spec.input_type,
                    spec.order_by[0].clone(),
                    spec.quantile(),
                ))
            }
            func if func.accepts_order_by() && !spec.order_by.is_empty() => {
                State::Collection(OrderedCollection::new(
                    spec.order_by.clone(),
                    spec.quantile(),
                    spec.ignore_nulls,
                    spec.limit,
                ))
            }
            AggFunc::StringAgg => State::String(None),
            AggFunc::ArrayAgg => {
                let mut builder = VariantBuilder::new();
                builder.begin_array();
                State::Array {
                    builder,
                    count: 0,
                    encoded: 12,
                    ignore_nulls: spec.ignore_nulls,
                    limit: spec.limit,
                }
            }
            AggFunc::JsonObjectAgg => State::JsonObject {
                entries: BTreeMap::new(),
                heap_bytes: 0,
                ignore_nulls: spec.ignore_nulls,
            },
            AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => State::Bitwise(None),
            AggFunc::ApproxCountDistinct => {
                let precision = spec.hll_precision();
                State::Sketch(Sketch(
                    HllUnion::new(precision).expect("valid HLL precision"),
                    precision,
                ))
            }
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantiles => State::TDigest {
                digest: Digest(TDigestMut::new(TDIGEST_K).expect("valid TDigest k")),
                quantiles: spec.quantiles(),
            },
            AggFunc::ApproxQuantile => State::UddSketch {
                sketch: UddSketch::new(UDDSKETCH_MAX_BUCKETS, UDDSKETCH_ALPHA)
                    .expect("valid UDDSketch parameters"),
                quantile: spec.quantile(),
            },
            AggFunc::Median | AggFunc::PercentileCont => State::Samples {
                samples: Vec::new(),
                quantile: spec.quantile(),
            },
            _ => unreachable!("aggregate uses a dedicated accumulator"),
        };
        Self {
            func: spec.func,
            state,
            overflow: false,
        }
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        let dynamic = match &self.state {
            State::Moments(_) => 0,
            State::Collection(c) => c.allocated(),
            State::Mode(m) => m.allocated(),
            State::PercentileDisc(d) => d.allocated(),
            State::Value(v) => v.as_ref().map_or(0, value_bytes),
            State::Ordered(pair) => pair
                .as_ref()
                .map_or(0, |(a, b)| value_bytes(a).saturating_add(value_bytes(b))),
            State::String(pair) => pair.as_ref().map_or(0, |(value, sep)| {
                value.capacity().saturating_add(sep.capacity())
            }),
            State::Array {
                builder, encoded, ..
            } => builder.allocated_bytes().max(*encoded),
            State::JsonObject {
                entries,
                heap_bytes,
                ..
            } => entries
                .len()
                .saturating_mul(std::mem::size_of::<(String, VariantValue)>().saturating_add(32))
                .saturating_add(*heap_bytes),
            State::Bitwise(_) => 0,
            State::Sketch(sketch) => sketch.0.estimated_size(),
            State::TDigest { digest, quantiles } => {
                digest
                    .0
                    .estimated_size()
                    .saturating_add(quantiles.as_ref().map_or(0, |q| {
                        q.capacity().saturating_mul(std::mem::size_of::<f64>())
                    }))
            }
            State::UddSketch { sketch, .. } => sketch.estimated_size(),
            State::Samples { samples, .. } => samples
                .capacity()
                .saturating_mul(std::mem::size_of::<u64>()),
        };
        // Emission and driver-state merges may temporarily own a second copy.
        std::mem::size_of::<Self>().saturating_add(dynamic.saturating_mul(2))
    }

    /// Returns true only when this accumulator requires per-row `order_keys` passed to `add_row`.
    pub(crate) fn needs_order_keys(&self) -> bool {
        matches!(self.state, State::Collection(_))
    }

    pub(crate) fn add_ordered(
        &mut self,
        value: ScalarValue,
        separator: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        let State::Collection(state) = &mut self.state else {
            // Order-insensitive aggregates accumulate the same state without sort keys.
            return self.add(&value, separator.as_ref());
        };
        if self.func == AggFunc::PercentileDisc
            && separator.as_ref().is_some_and(ScalarValue::is_null)
        {
            return;
        }
        if !self.overflow
            && ((self.func == AggFunc::ArrayAgg && !state.ignore_nulls()) || !value.is_null())
        {
            state.push(
                value,
                if self.func == AggFunc::StringAgg {
                    separator
                } else {
                    None
                },
                keys,
            );
            self.overflow = state.allocated() > MAX_VALUE_BYTES;
        }
    }

    /// Only these states can stop consuming already evaluated values.
    pub(crate) fn is_decided(&self) -> bool {
        matches!(&self.state, State::Value(Some(v)) if decided(self.func, v))
    }

    /// Unordered inputs are already evaluated. Borrow text and materialize a
    /// candidate only if it can still change this group's answer.
    pub(crate) fn add_input(
        &mut self,
        value: &Value,
        extra: Option<&Value>,
        row: usize,
        input_type: &DataType,
    ) {
        if self.overflow {
            return;
        }
        match &mut self.state {
            State::Value(Some(v)) if decided(self.func, v) => {}
            State::Moments(m) if matches!(input_type, DataType::Float64 | DataType::Float32) => {
                match value.float_f64_at(row) {
                    Some(None) => {}
                    Some(Some(x)) => {
                        if self.func.uses_pairs() {
                            match extra.and_then(|v| v.float_f64_at(row)) {
                                Some(None) => {}
                                Some(Some(y)) => self.overflow |= !m.add_f64_pair(x, y),
                                None => {
                                    if let Some(ev) = extra {
                                        self.overflow |= !m
                                            .add_values(&value.scalar_at(row), &ev.scalar_at(row));
                                    }
                                }
                            }
                        } else {
                            self.overflow |= !m.add_f64_pair(x, x);
                        }
                    }
                    None => self.add(
                        &value.scalar_at(row),
                        extra.map(|v| v.scalar_at(row)).as_ref(),
                    ),
                }
            }
            State::Samples { samples, quantile } => {
                if quantile.is_none() {
                    return;
                }
                match value.numeric_f64_at(row) {
                    Some(None) => {}
                    Some(Some(x)) => {
                        if samples.len() >= MAX_VALUE_BYTES / std::mem::size_of::<u64>() {
                            self.overflow = true;
                        } else {
                            samples.push(crate::operators::ordering::encode_f64_ord(x));
                        }
                    }
                    None => self.add(&value.scalar_at(row), None),
                }
            }
            State::Mode(mode) => {
                match input_type {
                    DataType::Int64 => match value.i64_at(row) {
                        Some(Some(v)) => mode.add_i64(v, 1),
                        Some(None) => return,
                        None => mode.add_scalar(value.scalar_at(row)),
                    },
                    DataType::Int32 => match value.i32_at(row) {
                        Some(Some(v)) => mode.add_i32(v, 1),
                        Some(None) => return,
                        None => mode.add_scalar(value.scalar_at(row)),
                    },
                    DataType::Float64 => match value.exact_f64_at(row) {
                        Some(Some(v)) => mode.add_f64(v, 1),
                        Some(None) => return,
                        None => mode.add_scalar(value.scalar_at(row)),
                    },
                    DataType::Utf8 => {
                        if let Some(text) = value.text_at(row) {
                            mode.add_str(text, 1);
                        } else {
                            return;
                        }
                    }
                    _ => mode.add_scalar(value.scalar_at(row)),
                }
                self.overflow = mode.allocated() > MAX_VALUE_BYTES;
            }
            State::PercentileDisc(disc) => {
                if !disc.has_quantile() {
                    return;
                }
                match input_type {
                    DataType::Int64 => match value.i64_at(row) {
                        Some(Some(v)) => disc.add_i64(v),
                        Some(None) => return,
                        None => disc.add_scalar(value.scalar_at(row)),
                    },
                    DataType::Int32 => match value.i32_at(row) {
                        Some(Some(v)) => disc.add_i32(v),
                        Some(None) => return,
                        None => disc.add_scalar(value.scalar_at(row)),
                    },
                    DataType::Float64 => match value.exact_f64_at(row) {
                        Some(Some(v)) => disc.add_f64(v),
                        Some(None) => return,
                        None => disc.add_scalar(value.scalar_at(row)),
                    },
                    _ => disc.add_scalar(value.scalar_at(row)),
                }
                self.overflow = disc.allocated() > MAX_VALUE_BYTES;
            }
            State::Ordered(slot) => {
                #[cfg(feature = "test-utils")]
                crate::operators::hash_agg::filtered::arg_stats::record(|s| s.scalar_at += 1);
                let Some(order) = extra.map(|v| v.scalar_at(row)).filter(|v| !v.is_null()) else {
                    return;
                };
                if wins(self.func, slot, &order) {
                    #[cfg(feature = "test-utils")]
                    crate::operators::hash_agg::filtered::arg_stats::record(|s| s.scalar_at += 1);
                    let value = value.scalar_at(row);
                    *slot = Some((value, order));
                }
            }
            State::String(slot) => {
                if let Some(text) = value.text_at(row) {
                    let sep = extra.map_or(",", |v| v.text_at(row).unwrap_or(""));
                    self.overflow = !add_string(slot, text, sep);
                }
            }
            State::Array {
                builder,
                count,
                encoded,
                ignore_nulls,
                limit,
            } if *input_type == DataType::Utf8 => {
                if limit.is_some_and(|k| *count >= k) {
                    return;
                }
                let text = value.text_at(row);
                if text.is_none() && *ignore_nulls {
                    return;
                }
                let bytes = text.map_or(0, str::len).saturating_add(24);
                if encoded.saturating_add(bytes) > MAX_VALUE_BYTES {
                    self.overflow = true;
                    return;
                }
                if let Some(s) = text {
                    if builder.add_string(s).is_err() {
                        self.overflow = true;
                        return;
                    }
                } else {
                    builder.add_json_null();
                }
                *count += 1;
                *encoded += bytes;
            }
            State::TDigest { digest, quantiles } => {
                if quantiles.is_none() {
                    return;
                }
                match value.numeric_f64_at(row) {
                    Some(None) => {}
                    Some(Some(x)) => digest.0.update(x),
                    None => self.add(&value.scalar_at(row), None),
                }
            }
            State::UddSketch { sketch, quantile } => {
                if quantile.is_none() {
                    return;
                }
                match value.numeric_f64_at(row) {
                    Some(None) => {}
                    Some(Some(x)) => sketch.update(x),
                    None => self.add(&value.scalar_at(row), None),
                }
            }
            State::JsonObject {
                entries,
                heap_bytes,
                ignore_nulls,
            } => {
                let Some(key) = value.text_at(row) else {
                    return;
                };
                let val = extra
                    .map(|v| v.scalar_at(row))
                    .unwrap_or(ScalarValue::Null(DataType::Null));
                if *ignore_nulls && val.is_null() {
                    return;
                }
                if !insert_json_entry(entries, heap_bytes, key, &val) {
                    self.overflow = true;
                }
            }
            _ => self.add(
                &value.scalar_at(row),
                extra.map(|v| v.scalar_at(row)).as_ref(),
            ),
        }
    }

    /// The ordering key of the current ARG_MIN / ARG_MAX winner: `Some(None)`
    /// before any row qualifies, and None for every other aggregate.
    pub(crate) fn arg_order(&self) -> Option<Option<&ScalarValue>> {
        match &self.state {
            State::Ordered(slot) => Some(slot.as_ref().map(|(_, order)| order)),
            _ => None,
        }
    }

    /// Replaces the ARG_MIN / ARG_MAX winner. The caller has checked that the
    /// ordering key is non-NULL and strictly beats the current one; the payload
    /// may be NULL and is retained as the winner's value.
    pub(crate) fn set_arg_winner(&mut self, value: ScalarValue, order: ScalarValue) {
        debug_assert!(!order.is_null());
        let State::Ordered(slot) = &mut self.state else {
            unreachable!("ARG_MIN and ARG_MAX keep an ordered state")
        };
        *slot = Some((value, order));
    }

    pub fn add(&mut self, value: &ScalarValue, extra: Option<&ScalarValue>) {
        if self.overflow
            || (value.is_null()
                && !matches!(
                    self.func,
                    AggFunc::ArrayAgg | AggFunc::ArgMin | AggFunc::ArgMax
                ))
        {
            return;
        }
        match &mut self.state {
            State::Moments(m) => {
                let y = if self.func.uses_pairs() {
                    extra
                } else {
                    Some(value)
                };
                if let Some(y) = y {
                    self.overflow |= !m.add_values(value, y);
                }
            }
            State::Collection(_) => unreachable!("ordered input needs its sort keys"),
            State::Mode(mode) => {
                mode.add_scalar(value.clone());
                self.overflow = mode.allocated() > MAX_VALUE_BYTES;
            }
            State::PercentileDisc(disc) => {
                if !disc.has_quantile() || extra.is_some_and(ScalarValue::is_null) {
                    return;
                }
                disc.add_scalar(value.clone());
                self.overflow = disc.allocated() > MAX_VALUE_BYTES;
            }
            State::Value(slot) => match (self.func, value) {
                (AggFunc::BoolAnd | AggFunc::BoolOr, ScalarValue::Boolean(value)) => {
                    let next = match slot {
                        Some(ScalarValue::Boolean(previous)) if self.func == AggFunc::BoolAnd => {
                            *previous && *value
                        }
                        Some(ScalarValue::Boolean(previous)) => *previous || *value,
                        _ => *value,
                    };
                    *slot = Some(ScalarValue::Boolean(next));
                }
                (AggFunc::AnyValue, _) if slot.is_none() => *slot = Some(value.clone()),
                _ => {}
            },
            State::Ordered(slot) => {
                let Some(order) = extra.filter(|v| !v.is_null()) else {
                    return;
                };
                if wins(self.func, slot, order) {
                    *slot = Some((value.clone(), order.clone()));
                }
            }
            State::String(slot) => {
                let ScalarValue::Utf8(value) = value else {
                    return;
                };
                let sep = match extra {
                    Some(ScalarValue::Utf8(sep)) => sep,
                    Some(ScalarValue::Null(_)) => "",
                    _ => ",",
                };
                self.overflow |= !add_string(slot, value, sep);
            }
            State::Array {
                builder,
                count,
                encoded,
                ignore_nulls,
                limit,
            } => {
                if (*ignore_nulls && value.is_null()) || limit.is_some_and(|k| *count >= k) {
                    return;
                }
                let bytes = value_bytes(value).saturating_add(24);
                if encoded.saturating_add(bytes) > MAX_VALUE_BYTES {
                    self.overflow = true;
                    return;
                }
                if builder.add_scalar(value).is_err() {
                    self.overflow = true;
                    return;
                }
                *count += 1;
                *encoded += bytes;
            }
            State::JsonObject {
                entries,
                heap_bytes,
                ignore_nulls,
            } => {
                let ScalarValue::Utf8(key) = value else {
                    return;
                };
                let val = extra.cloned().unwrap_or(ScalarValue::Null(DataType::Null));
                if *ignore_nulls && val.is_null() {
                    return;
                }
                if !insert_json_entry(entries, heap_bytes, key, &val) {
                    self.overflow = true;
                }
            }
            State::Bitwise(slot) => {
                let Some(bits) = scalar_as_bits(value) else {
                    return;
                };
                *slot = Some(match *slot {
                    Some(prev) => combine_bits(self.func, prev, bits),
                    None => bits,
                });
            }
            State::Sketch(sketch) => sketch.0.update_value(value),
            State::TDigest { digest, quantiles } => {
                if quantiles.is_none() {
                    return;
                }
                if let Some(x) = scalar_as_f64(value) {
                    digest.0.update(x);
                }
            }
            State::UddSketch { sketch, quantile } => {
                if quantile.is_some()
                    && let Some(x) = scalar_as_f64(value)
                {
                    sketch.update(x);
                }
            }
            State::Samples { samples, quantile } => {
                if quantile.is_none() {
                    return;
                }
                if let Some(value) = quantile_sample(value) {
                    if samples.len() >= MAX_VALUE_BYTES / std::mem::size_of::<u64>() {
                        self.overflow = true;
                    } else {
                        samples.push(value);
                    }
                }
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        self.overflow |= other.overflow;
        if self.overflow {
            return;
        }
        match &other.state {
            State::Moments(src) => {
                let State::Moments(dst) = &mut self.state else {
                    unreachable!()
                };
                self.overflow |= !dst.merge(src);
            }
            State::Collection(other) => {
                let State::Collection(state) = &mut self.state else {
                    unreachable!()
                };
                state.merge(other);
                self.overflow |= state.allocated() > MAX_VALUE_BYTES;
            }
            State::Mode(other) => {
                let State::Mode(state) = &mut self.state else {
                    unreachable!()
                };
                state.merge(other);
                self.overflow |= state.allocated() > MAX_VALUE_BYTES;
            }
            State::PercentileDisc(other) => {
                let State::PercentileDisc(state) = &mut self.state else {
                    unreachable!()
                };
                state.merge(other);
                self.overflow |= state.allocated() > MAX_VALUE_BYTES;
            }
            State::Value(Some(value)) => self.add(value, None),
            State::Ordered(Some((value, order))) => self.add(value, Some(order)),
            State::String(Some((value, sep))) => {
                let State::String(slot) = &mut self.state else {
                    unreachable!()
                };
                self.overflow |= !add_string(slot, value, sep);
            }
            State::Array { count, .. } if *count > 0 => match other.array_value() {
                Ok(Some(array)) => self.merge_array(&array),
                Ok(None) => {}
                Err(_) => self.overflow = true,
            },
            State::JsonObject {
                entries: src_entries,
                ..
            } if !src_entries.is_empty() => {
                let State::JsonObject {
                    entries,
                    heap_bytes,
                    ..
                } = &mut self.state
                else {
                    unreachable!()
                };
                for (k, v) in src_entries {
                    if !insert_json_variant(entries, heap_bytes, k, v.clone()) {
                        self.overflow = true;
                        break;
                    }
                }
            }
            State::Bitwise(Some(bits)) => {
                let State::Bitwise(slot) = &mut self.state else {
                    unreachable!()
                };
                *slot = Some(match *slot {
                    Some(prev) => combine_bits(self.func, prev, *bits),
                    None => *bits,
                });
            }
            State::Sketch(other) => {
                let State::Sketch(sketch) = &mut self.state else {
                    unreachable!()
                };
                sketch.0.update(&other.0.to_sketch(HllType::Hll8));
            }
            State::TDigest { digest: src, .. } => {
                let State::TDigest { digest, .. } = &mut self.state else {
                    unreachable!()
                };
                digest.0.merge(&src.0);
            }
            State::UddSketch { sketch: src, .. } => {
                let State::UddSketch { sketch, .. } = &mut self.state else {
                    unreachable!()
                };
                self.overflow |= sketch.merge(src).is_err();
            }
            State::Samples { samples: src, .. } => {
                let State::Samples { samples, .. } = &mut self.state else {
                    unreachable!()
                };
                if samples.len().saturating_add(src.len())
                    > MAX_VALUE_BYTES / std::mem::size_of::<u64>()
                {
                    self.overflow = true;
                } else {
                    samples.extend_from_slice(src);
                }
            }
            _ => {}
        }
    }

    fn array_value(&self) -> Result<Option<VariantValue>, goose_ir::IrError> {
        if let State::Array { builder, count, .. } = &self.state
            && *count != 0
        {
            let mut builder = builder.clone();
            builder.end_array()?;
            return builder.finish().map(Some);
        }
        Ok(None)
    }

    fn merge_array(&mut self, value: &VariantValue) {
        let State::Array {
            builder,
            count,
            encoded,
            limit,
            ..
        } = &mut self.state
        else {
            unreachable!()
        };
        let VariantRef::Array(array) = value.as_ref() else {
            return;
        };
        let take = match *limit {
            Some(k) => k.saturating_sub(*count).min(array.len()),
            None => array.len(),
        };
        if take == 0 {
            return;
        }
        let incoming = value
            .as_bytes()
            .len()
            .saturating_add(take.saturating_mul(8));
        if encoded.saturating_add(incoming) > MAX_VALUE_BYTES {
            self.overflow = true;
        } else {
            for element in array.iter().take(take) {
                if builder.add_value(element).is_err() {
                    self.overflow = true;
                    return;
                }
            }
            *count += take;
            *encoded += incoming;
        }
    }

    fn json_object_value(&self) -> Result<Option<VariantValue>, goose_ir::IrError> {
        let State::JsonObject { entries, .. } = &self.state else {
            return Ok(None);
        };
        if entries.is_empty() {
            return Ok(None);
        }
        let mut builder = VariantBuilder::new();
        builder.begin_object();
        for (k, v) in entries {
            builder.add_string(k)?;
            builder.add_value(v.as_ref())?;
        }
        builder.end_object()?;
        builder.finish().map(Some)
    }

    pub fn merge_partial(
        &mut self,
        first: ScalarValue,
        second: Option<ScalarValue>,
    ) -> exn::Result<(), ExecError> {
        if let State::Moments(dst) = &mut self.state {
            let ScalarValue::Binary(bytes) = first else {
                exn::bail!(ExecError::invalid_sql("Expected binary moments"));
            };
            self.overflow |= !dst.merge(&Moments::decode_for(self.func, &bytes)?);
            return Ok(());
        }
        if let State::Collection(c) = &mut self.state {
            let ScalarValue::Binary(data) = first else {
                exn::bail!(ExecError::invalid_sql("Invalid ordered aggregate state"));
            };
            c.merge_encoded(&data)?;
            self.overflow |= c.allocated() > MAX_VALUE_BYTES;
            return Ok(());
        }
        if let State::Mode(m) = &mut self.state {
            let ScalarValue::Binary(data) = first else {
                exn::bail!(ExecError::invalid_sql("Invalid MODE aggregate state"));
            };
            m.merge_encoded(&data)?;
            self.overflow |= m.allocated() > MAX_VALUE_BYTES;
            return Ok(());
        }
        if let State::PercentileDisc(d) = &mut self.state {
            let ScalarValue::Binary(data) = first else {
                exn::bail!(ExecError::invalid_sql(
                    "Invalid PERCENTILE_DISC aggregate state"
                ));
            };
            d.merge_encoded(&data)?;
            self.overflow |= d.allocated() > MAX_VALUE_BYTES;
            return Ok(());
        }
        if first.is_null() && !matches!(self.func, AggFunc::ArgMin | AggFunc::ArgMax) {
            return Ok(());
        }
        match self.func {
            AggFunc::ArrayAgg => match first {
                ScalarValue::Variant(v) if matches!(v.as_ref(), VariantRef::Array(_)) => {
                    self.merge_array(&v)
                }
                _ => exn::bail!(ExecError::invalid_sql("Invalid ARRAY_AGG partial state")),
            },
            AggFunc::JsonObjectAgg => match first {
                ScalarValue::Variant(v) => {
                    let VariantRef::Object(obj) = v.as_ref() else {
                        exn::bail!(ExecError::invalid_sql(
                            "Invalid JSON_OBJECT_AGG partial state"
                        ));
                    };
                    let State::JsonObject {
                        entries,
                        heap_bytes,
                        ..
                    } = &mut self.state
                    else {
                        unreachable!()
                    };
                    for (key, val_ref) in obj.iter() {
                        let mut b = VariantBuilder::new();
                        b.add_value(val_ref).map_err(ExecError::from)?;
                        let owned = b.finish().map_err(ExecError::from)?;
                        if !insert_json_variant(entries, heap_bytes, key, owned) {
                            self.overflow = true;
                            break;
                        }
                    }
                }
                _ => exn::bail!(ExecError::invalid_sql(
                    "Invalid JSON_OBJECT_AGG partial state"
                )),
            },
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantiles => {
                let ScalarValue::Binary(bytes) = first else {
                    exn::bail!(ExecError::invalid_sql("Invalid TDigest partial state"));
                };
                let incoming = TDigestMut::deserialize(&bytes)
                    .map_err(|_| ExecError::invalid_sql("Invalid TDigest partial state"))?;
                let State::TDigest { digest, .. } = &mut self.state else {
                    unreachable!()
                };
                digest.0.merge(&incoming);
            }
            AggFunc::ApproxQuantile => {
                let ScalarValue::Binary(bytes) = first else {
                    exn::bail!(ExecError::invalid_sql(
                        "Invalid APPROX_QUANTILE partial state"
                    ));
                };
                let invalid = |_| ExecError::invalid_sql("Invalid APPROX_QUANTILE partial state");
                let incoming = UddSketch::deserialize(&bytes).map_err(invalid)?;
                let State::UddSketch { sketch, .. } = &mut self.state else {
                    unreachable!()
                };
                sketch.merge(&incoming).map_err(invalid)?;
            }
            AggFunc::ApproxCountDistinct => {
                let ScalarValue::Variant(v) = first else {
                    exn::bail!(ExecError::invalid_sql("Invalid HLL partial state"));
                };
                let VariantRef::Binary(data) = v.as_ref() else {
                    exn::bail!(ExecError::invalid_sql("Invalid HLL partial state"));
                };
                let State::Sketch(sketch) = &mut self.state else {
                    unreachable!()
                };
                if data.len() > 64 + (1_usize << sketch.1) {
                    exn::bail!(ExecError::invalid_sql(
                        "HLL partial state exceeds sketch size"
                    ));
                }
                let incoming = HllSketch::deserialize(data)
                    .map_err(|_| ExecError::invalid_sql("Invalid HLL partial state"))?;
                if incoming.lg_config_k() != sketch.1 {
                    exn::bail!(ExecError::invalid_sql("Invalid HLL partial precision"));
                }
                sketch.0.update(&incoming);
            }
            _ => self.add(&first, second.as_ref()),
        }
        Ok(())
    }

    pub fn partial(&self, spec: &AggSpec) -> exn::Result<Vec<ScalarValue>, ExecError> {
        self.check_size()?;
        Ok(match &self.state {
            State::Moments(m) => vec![ScalarValue::Binary(m.encode())],
            State::Collection(c) => vec![ScalarValue::Binary(c.encode())],
            State::Mode(m) => vec![ScalarValue::Binary(m.encode())],
            State::PercentileDisc(d) => vec![ScalarValue::Binary(d.encode())],
            State::Ordered(Some((value, order))) => vec![value.clone(), order.clone()],
            State::Ordered(None) => vec![
                ScalarValue::Null(spec.output_type.clone()),
                ScalarValue::Null(spec.extra_type.clone()),
            ],
            State::String(Some((value, sep))) => vec![
                ScalarValue::Utf8(value.clone()),
                ScalarValue::Utf8(sep.clone()),
            ],
            State::String(None) => vec![ScalarValue::Null(DataType::Utf8); 2],
            State::Sketch(sketch) => vec![ScalarValue::Variant(
                VariantValue::binary(&sketch.0.serialize(HllType::Hll8))
                    .map_err(ExecError::from)?,
            )],
            State::TDigest { digest, .. } => {
                let mut clone = digest.0.clone();
                vec![ScalarValue::Binary(clone.serialize())]
            }
            State::UddSketch { sketch, .. } => vec![ScalarValue::Binary(sketch.serialize())],
            State::Samples { .. } => {
                exn::bail!(ExecError::internal("Quantile has no decomposable state"))
            }
            _ => vec![self.finish(&spec.output_type)?],
        })
    }

    fn check_size(&self) -> exn::Result<(), ExecError> {
        if self.overflow {
            exn::bail!(ExecError::overflow(
                "Aggregate value exceeds vector size limit"
            ));
        }
        Ok(())
    }

    pub fn finish(&self, dt: &DataType) -> exn::Result<ScalarValue, ExecError> {
        self.check_size()?;
        let null = || ScalarValue::Null(dt.clone());
        Ok(match &self.state {
            State::Moments(m) => m
                .finish(self.func)
                .map(ScalarValue::Float64)
                .unwrap_or_else(null),
            State::Collection(c) => c.finish(self.func, dt)?,
            State::Mode(m) => m.finish(dt),
            State::PercentileDisc(d) => d.finish(dt),
            State::Value(v) => v.clone().unwrap_or_else(null),
            State::Ordered(v) => v.as_ref().map(|(v, _)| v.clone()).unwrap_or_else(null),
            State::String(v) => v
                .as_ref()
                .map(|(v, _)| ScalarValue::Utf8(v.clone()))
                .unwrap_or_else(null),
            State::Array { .. } => self
                .array_value()
                .map_err(ExecError::from)?
                .map(ScalarValue::Variant)
                .unwrap_or_else(null),
            State::JsonObject { .. } => self
                .json_object_value()
                .map_err(ExecError::from)?
                .map(ScalarValue::Variant)
                .unwrap_or_else(null),
            State::Bitwise(slot) => match slot {
                Some(bits) => bits_to_scalar(*bits, dt),
                None => null(),
            },
            State::Sketch(sketch) => ScalarValue::Int64(sketch.0.estimate().round() as i64),
            State::TDigest {
                digest,
                quantiles: Some(qs),
            } if !digest.0.is_empty() => {
                let mut d = digest.0.clone();
                if self.func == AggFunc::ApproxPercentile {
                    let q = qs[0];
                    match d
                        .quantile(q)
                        .map_err(|_| ExecError::invalid_sql("Invalid quantile"))?
                    {
                        Some(v) => ScalarValue::Float64(v),
                        None => null(),
                    }
                } else {
                    let mut arr = VariantBuilder::new();
                    arr.begin_array();
                    for &q in qs {
                        let Some(v) = d
                            .quantile(q)
                            .map_err(|_| ExecError::invalid_sql("Invalid quantile"))?
                        else {
                            return Ok(null());
                        };
                        arr.add_f64(v);
                    }
                    arr.end_array().map_err(ExecError::from)?;
                    ScalarValue::Variant(arr.finish().map_err(ExecError::from)?)
                }
            }
            State::TDigest { .. } => null(),
            State::UddSketch {
                sketch,
                quantile: Some(q),
            } => sketch
                .quantile(*q)
                .map_err(|_| ExecError::invalid_sql("Invalid quantile"))?
                .map(ScalarValue::Float64)
                .unwrap_or_else(null),
            State::UddSketch { .. } => null(),
            State::Samples {
                samples,
                quantile: Some(quantile),
            } if !samples.is_empty() => {
                let mut samples = samples.clone();
                let (lo, hi, fraction) = quantile_index(samples.len(), *quantile);
                let (lower, upper, _) = samples.select_nth_unstable(hi);
                let lower = if lo == hi {
                    *upper
                } else {
                    *lower.iter().max().unwrap()
                };
                quantile_result(dt, lower, *upper, fraction)
            }
            State::Samples { .. } => null(),
        })
    }
}

// Quickselect and spill radix selection share unsigned, order-preserving keys.
// Flip the sign bit for temporal values to keep every microsecond exact.
const SIGN: u64 = 1 << 63;

pub(crate) fn quantile_sample(value: &ScalarValue) -> Option<u64> {
    match value {
        ScalarValue::Date32(days) => Some((i64::from(*days) as u64) ^ SIGN),
        ScalarValue::TimestampMicros(us) => Some((*us as u64) ^ SIGN),
        _ => scalar_as_f64(value).map(crate::operators::ordering::encode_f64_ord),
    }
}

pub(crate) fn quantile_result(dt: &DataType, lo: u64, hi: u64, fraction: f64) -> ScalarValue {
    // Temporal MEDIAN rounds a fractional day or microsecond toward the earlier instant.
    let midpoint = || (lo.midpoint(hi) ^ SIGN) as i64;
    match dt {
        DataType::Date32 => ScalarValue::Date32(midpoint() as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(midpoint()),
        _ => {
            let decode = |key: u64| f64::from_bits(if key & SIGN == 0 { !key } else { key ^ SIGN });
            ScalarValue::Float64(interpolate(decode(lo), decode(hi), fraction))
        }
    }
}

pub(crate) fn quantile_index(count: usize, q: f64) -> (usize, usize, f64) {
    let max = count.saturating_sub(1);
    let index = max as f64 * q.clamp(0.0, 1.0);
    let lo = (index.floor() as usize).min(max);
    let hi = (index.ceil() as usize).min(max);
    (lo, hi, index.fract())
}

fn interpolate(lo: f64, hi: f64, fraction: f64) -> f64 {
    if fraction == 0.0 || lo == hi {
        lo
    } else {
        // The convex form cannot overflow from subtracting opposite-sign finite endpoints.
        lo * (1.0 - fraction) + hi * fraction
    }
}

pub(crate) fn value_bytes(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(v) => v.capacity(),
        ScalarValue::Binary(v) => v.capacity(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

fn decided(func: AggFunc, value: &ScalarValue) -> bool {
    matches!(
        (func, value),
        (AggFunc::AnyValue, _)
            | (AggFunc::BoolAnd, ScalarValue::Boolean(false))
            | (AggFunc::BoolOr, ScalarValue::Boolean(true))
    )
}

pub fn wins(func: AggFunc, slot: &Option<(ScalarValue, ScalarValue)>, order: &ScalarValue) -> bool {
    slot.as_ref().is_none_or(|(_, current)| {
        if func == AggFunc::ArgMin {
            order < current
        } else {
            order > current
        }
    })
}

fn insert_json_entry(
    entries: &mut BTreeMap<String, VariantValue>,
    heap_bytes: &mut usize,
    key: &str,
    val: &ScalarValue,
) -> bool {
    let mut b = VariantBuilder::new();
    if b.add_scalar(val).is_err() {
        return false;
    }
    let Ok(owned) = b.finish() else {
        return false;
    };
    insert_json_variant(entries, heap_bytes, key, owned)
}

fn insert_json_variant(
    entries: &mut BTreeMap<String, VariantValue>,
    heap_bytes: &mut usize,
    key: &str,
    val: VariantValue,
) -> bool {
    let val_bytes = val.as_bytes().len();
    if let Some(existing) = entries.get_mut(key) {
        let old_bytes = existing.as_bytes().len();
        let next_bytes = heap_bytes
            .saturating_sub(old_bytes)
            .saturating_add(val_bytes);
        if next_bytes > MAX_VALUE_BYTES {
            return false;
        }
        *existing = val;
        *heap_bytes = next_bytes;
        return true;
    }
    let key_owned = key.to_owned();
    let added = key_owned
        .capacity()
        .saturating_add(val_bytes)
        .saturating_add(32);
    if heap_bytes.saturating_add(added) > MAX_VALUE_BYTES {
        return false;
    }
    entries.insert(key_owned, val);
    *heap_bytes += added;
    true
}

fn scalar_as_bits(value: &ScalarValue) -> Option<u64> {
    Some(match value {
        ScalarValue::Int8(v) => *v as u64,
        ScalarValue::Int16(v) => *v as u64,
        ScalarValue::Int32(v) => *v as u64,
        ScalarValue::Int64(v) => *v as u64,
        ScalarValue::UInt8(v) => u64::from(*v),
        ScalarValue::UInt16(v) => u64::from(*v),
        ScalarValue::UInt32(v) => u64::from(*v),
        ScalarValue::UInt64(v) => *v,
        _ => return None,
    })
}

fn combine_bits(func: AggFunc, a: u64, b: u64) -> u64 {
    match func {
        AggFunc::BitAndAgg => a & b,
        AggFunc::BitOrAgg => a | b,
        AggFunc::BitXorAgg => a ^ b,
        _ => unreachable!(),
    }
}

fn bits_to_scalar(bits: u64, dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Int8 => ScalarValue::Int8(bits as i8),
        DataType::Int16 => ScalarValue::Int16(bits as i16),
        DataType::Int32 => ScalarValue::Int32(bits as i32),
        DataType::Int64 => ScalarValue::Int64(bits as i64),
        DataType::UInt8 => ScalarValue::UInt8(bits as u8),
        DataType::UInt16 => ScalarValue::UInt16(bits as u16),
        DataType::UInt32 => ScalarValue::UInt32(bits as u32),
        DataType::UInt64 => ScalarValue::UInt64(bits),
        _ => ScalarValue::Null(dt.clone()),
    }
}

fn add_string(slot: &mut Option<(String, String)>, value: &str, sep: &str) -> bool {
    if let Some((joined, _)) = slot {
        if joined
            .len()
            .saturating_add(sep.len())
            .saturating_add(value.len())
            > MAX_VALUE_BYTES
        {
            return false;
        }
        joined.push_str(sep);
        joined.push_str(value);
    } else if sep.len().saturating_add(value.len()) > MAX_VALUE_BYTES {
        return false;
    } else {
        *slot = Some((value.to_owned(), sep.to_owned()));
    }
    true
}
