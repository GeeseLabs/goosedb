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

use datasketches::hll::HllSketch;
use datasketches::hll::HllType;
use datasketches::hll::HllUnion;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;
use goose_ir::VariantValue;
use goose_ir::variant::VariantRef;

use super::AggSpec;
use super::filtered::Value;
use super::moments::Moments;
use super::ordered::ModeState;
use super::ordered::OrderedCollection;
use super::ordered::PercentileDiscState;
use super::scalar_as_f64;
use crate::error::ExecError;

// The vector format uses 32-bit offsets for variable-width values.
const MAX_VALUE_BYTES: usize = i32::MAX as usize;

#[derive(Clone)]
struct Sketch(HllUnion, u8);

impl std::fmt::Debug for Sketch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Hll").field(&self.0.estimate()).finish()
    }
}

#[derive(Clone, Debug)]
enum State {
    Moments(Moments),
    Value(Option<ScalarValue>),
    Collection(OrderedCollection),
    Mode(ModeState),
    PercentileDisc(PercentileDiscState),
    Ordered(Option<(ScalarValue, ScalarValue)>),
    String(Option<(String, String)>),
    Array {
        builder: VariantBuilder,
        count: usize,
        encoded: usize,
    },
    Sketch(Sketch),
    Samples {
        samples: Vec<f64>,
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
            f if f.uses_moments() => State::Moments(Moments::default()),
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
            func if func.accepts_order_by() && !spec.order_by.is_empty() => State::Collection(
                OrderedCollection::new(spec.order_by.clone(), spec.quantile()),
            ),
            AggFunc::StringAgg => State::String(None),
            AggFunc::ArrayAgg => {
                let mut builder = VariantBuilder::new();
                builder.begin_array();
                State::Array {
                    builder,
                    count: 0,
                    encoded: 12,
                }
            }
            AggFunc::ApproxCountDistinct => {
                let precision = spec.hll_precision();
                State::Sketch(Sketch(
                    HllUnion::new(precision).expect("valid HLL precision"),
                    precision,
                ))
            }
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

    pub(super) fn memory_bytes(&self) -> usize {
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
            State::Sketch(sketch) => sketch.0.estimated_size(),
            State::Samples { samples, .. } => samples
                .capacity()
                .saturating_mul(std::mem::size_of::<f64>()),
        };
        // Emission and driver-state merges may temporarily own a second copy.
        std::mem::size_of::<Self>().saturating_add(dynamic.saturating_mul(2))
    }

    /// Returns true only when this accumulator requires per-row `order_keys` passed to `add_row`.
    pub(super) fn needs_order_keys(&self) -> bool {
        matches!(self.state, State::Collection(_))
    }

    pub(super) fn add_ordered(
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
        if !self.overflow && (self.func == AggFunc::ArrayAgg || !value.is_null()) {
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
    pub(super) fn is_decided(&self) -> bool {
        matches!(&self.state, State::Value(Some(v)) if decided(self.func, v))
    }

    /// Unordered inputs are already evaluated. Borrow text and materialize a
    /// candidate only if it can still change this group's answer.
    pub(super) fn add_input(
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
                        if samples.len() >= MAX_VALUE_BYTES / std::mem::size_of::<f64>() {
                            self.overflow = true;
                        } else {
                            samples.push(f64::from_bits(goose_ir::types::canonical_f64_bits(x)));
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
                super::filtered::arg_stats::record(|s| s.scalar_at += 1);
                let Some(order) = extra.map(|v| v.scalar_at(row)).filter(|v| !v.is_null()) else {
                    return;
                };
                if wins(self.func, slot, &order) {
                    #[cfg(feature = "test-utils")]
                    super::filtered::arg_stats::record(|s| s.scalar_at += 1);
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
            } if *input_type == DataType::Utf8 => {
                let text = value.text_at(row);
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
            _ => self.add(
                &value.scalar_at(row),
                extra.map(|v| v.scalar_at(row)).as_ref(),
            ),
        }
    }

    /// The ordering key of the current ARG_MIN / ARG_MAX winner: `Some(None)`
    /// before any row qualifies, and None for every other aggregate.
    pub(super) fn arg_order(&self) -> Option<Option<&ScalarValue>> {
        match &self.state {
            State::Ordered(slot) => Some(slot.as_ref().map(|(_, order)| order)),
            _ => None,
        }
    }

    /// Replaces the ARG_MIN / ARG_MAX winner. The caller has checked that the
    /// ordering key is non-NULL and strictly beats the current one; the payload
    /// may be NULL and is retained as the winner's value.
    pub(super) fn set_arg_winner(&mut self, value: ScalarValue, order: ScalarValue) {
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
            } => {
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
            State::Sketch(sketch) => sketch.0.update_value(value),
            State::Samples { samples, quantile } => {
                if quantile.is_none() {
                    return;
                }
                if let Some(value) = quantile_sample(value) {
                    if samples.len() >= MAX_VALUE_BYTES / std::mem::size_of::<f64>() {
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
            State::Array { count, encoded, .. } if *count > 0 => {
                let State::Array {
                    encoded: own_bytes, ..
                } = &self.state
                else {
                    unreachable!()
                };
                if own_bytes.saturating_add(*encoded) > MAX_VALUE_BYTES {
                    self.overflow = true;
                } else {
                    match other.array_value() {
                        Ok(Some(array)) => self.merge_array(&array),
                        Ok(None) => {}
                        Err(_) => self.overflow = true,
                    }
                }
            }
            State::Sketch(other) => {
                let State::Sketch(sketch) = &mut self.state else {
                    unreachable!()
                };
                sketch.0.update(&other.0.to_sketch(HllType::Hll8));
            }
            State::Samples { samples: src, .. } => {
                let State::Samples { samples, .. } = &mut self.state else {
                    unreachable!()
                };
                if samples.len().saturating_add(src.len())
                    > MAX_VALUE_BYTES / std::mem::size_of::<f64>()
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
        } = &mut self.state
        else {
            unreachable!()
        };
        let VariantRef::Array(array) = value.as_ref() else {
            return;
        };
        let incoming = value
            .as_bytes()
            .len()
            .saturating_add(array.len().saturating_mul(8));
        if encoded.saturating_add(incoming) > MAX_VALUE_BYTES {
            self.overflow = true;
        } else {
            for element in array.iter() {
                if builder.add_value(element).is_err() {
                    self.overflow = true;
                    return;
                }
            }
            *count += array.len();
            *encoded += incoming;
        }
    }

    pub(super) fn merge_partial(
        &mut self,
        first: ScalarValue,
        second: Option<ScalarValue>,
    ) -> exn::Result<(), ExecError> {
        if let State::Moments(dst) = &mut self.state {
            let ScalarValue::Binary(bytes) = first else {
                exn::bail!(ExecError::invalid_sql("Expected binary moments"));
            };
            self.overflow |= !dst.merge(&Moments::decode(&bytes)?);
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
            State::Sketch(sketch) => ScalarValue::Int64(sketch.0.estimate().round() as i64),
            State::Samples {
                samples,
                quantile: Some(quantile),
            } if !samples.is_empty() => {
                let mut samples = samples.clone();
                let (lo, hi, fraction) = quantile_index(samples.len(), *quantile);
                let (lower, upper, _) = samples.select_nth_unstable_by(hi, f64::total_cmp);
                let value = if lo == hi {
                    *upper
                } else {
                    let lower = lower.iter().copied().max_by(f64::total_cmp).unwrap();
                    interpolate(lower, *upper, fraction)
                };
                ScalarValue::Float64(value)
            }
            State::Samples { .. } => null(),
        })
    }
}

// Normalize NaNs and signed zero for identical ranks in quickselect and spill radix order.
pub(super) fn quantile_sample(value: &ScalarValue) -> Option<f64> {
    scalar_as_f64(value).map(|x| f64::from_bits(goose_ir::types::canonical_f64_bits(x)))
}

pub(super) fn quantile_index(count: usize, q: f64) -> (usize, usize, f64) {
    let max = count.saturating_sub(1);
    let index = max as f64 * q.clamp(0.0, 1.0);
    let lo = (index.floor() as usize).min(max);
    let hi = (index.ceil() as usize).min(max);
    (lo, hi, index.fract())
}

pub(super) fn interpolate(lo: f64, hi: f64, fraction: f64) -> f64 {
    if fraction == 0.0 || lo == hi {
        lo
    } else {
        // The convex form cannot overflow from subtracting opposite-sign finite endpoints.
        lo * (1.0 - fraction) + hi * fraction
    }
}

pub(super) fn value_bytes(value: &ScalarValue) -> usize {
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
