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

//! Shared pushed-aggregate partial-state builder (`ScanAggPartialBuilder`) and two-limb
//! wide-decimal carry accumulator (`WideDecimalAccumulator`) used by both Parquet and `.goose`
//! scans.

use std::sync::Arc;

use exn::Result;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::Vector;

use crate::IoError;

/// Carry radix (`10^19`) for two-limb `WideDecimalSum3` partial states.
pub const WIDE_DECIMAL_RADIX: i128 = 10_000_000_000_000_000_000;

/// Two-limb `i128` accumulator that keeps the common case in a single `i128` and carries whole
/// [`WIDE_DECIMAL_RADIX`] units into a high limb on overflow so later pages can cancel excess.
#[derive(Clone, Copy, Default, Debug)]
pub struct WideDecimalAccumulator {
    value: Option<i128>,
    high: i128,
}

impl WideDecimalAccumulator {
    #[inline]
    pub fn add(&mut self, v: i128) -> Result<(), IoError> {
        let current = self.value.unwrap_or_default();
        self.value = Some(if let Some(sum) = current.checked_add(v) {
            sum
        } else {
            let r = WIDE_DECIMAL_RADIX;
            self.high = self
                .high
                .checked_add(current / r + v / r)
                .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
            current % r + v % r
        });
        Ok(())
    }

    #[inline]
    pub fn value(&self) -> Option<i128> {
        self.value
    }

    #[inline]
    pub fn value_mut(&mut self) -> &mut Option<i128> {
        &mut self.value
    }

    #[inline]
    pub fn set_value(&mut self, v: i128) {
        self.value = Some(v);
    }

    pub fn narrow(self) -> Result<i128, IoError> {
        if self.high == 0 {
            return Ok(self.value.unwrap_or_default());
        }
        let (low, high) = self.parts()?;
        high.checked_mul(WIDE_DECIMAL_RADIX)
            .and_then(|v| v.checked_add(low))
            .ok_or_else(|| IoError::overflow("SUM accumulator overflow").into())
    }

    pub fn parts(self) -> Result<(i128, i128), IoError> {
        let v = self.value.unwrap_or_default();
        let r = WIDE_DECIMAL_RADIX;
        let high = self
            .high
            .checked_add(v / r)
            .ok_or_else(|| IoError::overflow("SUM accumulator overflow"))?;
        let low = v % r;
        // The wire format uses truncating division with like-signed limbs.
        let borrow = if low.signum() * high.signum() < 0 {
            high.signum()
        } else {
            0
        };
        Ok((low + borrow * r, high - borrow))
    }
}

/// Builds a single-row partial aggregate state [`RowVector`] matching a [`ScanAggSpec`] list and
/// its `partial_schema`.
pub struct ScanAggPartialBuilder {
    partial_schema: Arc<Schema>,
    columns: Vec<Vector>,
}

impl ScanAggPartialBuilder {
    pub fn new(partial_schema: Arc<Schema>) -> Self {
        let cap = partial_schema.len();
        Self {
            partial_schema,
            columns: Vec::with_capacity(cap),
        }
    }

    /// Appends one aggregate's partial-state column(s) from an integer/decimal accumulator.
    pub fn push_accumulated(
        &mut self,
        state_kind: &ScanAggStateKind,
        non_null_count: u64,
        acc: WideDecimalAccumulator,
    ) -> Result<(), IoError> {
        match state_kind {
            ScanAggStateKind::CountI64 => {
                self.columns.push(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                    nulls: None,
                }));
            }
            ScanAggStateKind::SignedIntSum2 => {
                if non_null_count == 0 {
                    let null_i64 = Vector::new_null(DataType::Int64, 1);
                    self.columns.push(null_i64.clone());
                    self.columns.push(null_i64);
                } else {
                    let sum = acc.narrow()?;
                    let lo = sum as i64;
                    let hi = (sum >> 64) as i64;
                    self.columns.push(Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&[lo]),
                        nulls: None,
                    }));
                    self.columns.push(Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&[hi]),
                        nulls: None,
                    }));
                }
            }
            ScanAggStateKind::DecimalSum1 { precision, scale } => {
                let dt = DataType::Decimal(*precision, *scale);
                if non_null_count == 0 {
                    self.columns.push(Vector::new_null(dt, 1));
                } else {
                    let sum =
                        goose_ir::decimal::checked_coefficient(acc.narrow()?, *precision, *scale)
                            .map_err(|_| IoError::overflow("Decimal SUM overflow"))?;
                    self.columns.push(Vector::Flat(FlatVector::Decimal128 {
                        values: AlignedBuffer::from_slice(&[sum]),
                        precision: *precision,
                        scale: *scale,
                        nulls: None,
                    }));
                }
            }
            ScanAggStateKind::WideDecimalSum3 { scale } => {
                let (low, high) = acc.parts()?;
                goose_ir::decimal::checked_coefficient(high, 38, 0)
                    .map_err(|_| IoError::overflow("Decimal SUM overflow"))?;
                self.columns.push(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&[non_null_count as i64]),
                    nulls: None,
                }));
                self.columns.push(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[low]),
                    precision: 38,
                    scale: *scale,
                    nulls: None,
                }));
                self.columns.push(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_slice(&[high]),
                    precision: 38,
                    scale: 0,
                    nulls: None,
                }));
            }
            ScanAggStateKind::MinMaxScalar { output_type } => {
                if non_null_count == 0 {
                    self.columns.push(Vector::new_null(output_type.clone(), 1));
                } else {
                    let v = acc.value().unwrap_or(0);
                    let scalar = match output_type {
                        DataType::Int8 => ScalarValue::Int8(v as i8),
                        DataType::Int16 => ScalarValue::Int16(v as i16),
                        DataType::Int32 => ScalarValue::Int32(v as i32),
                        DataType::Int64 => ScalarValue::Int64(v as i64),
                        DataType::UInt8 => ScalarValue::UInt8(v as u8),
                        DataType::UInt16 => ScalarValue::UInt16(v as u16),
                        DataType::UInt32 => ScalarValue::UInt32(v as u32),
                        DataType::UInt64 => ScalarValue::UInt64(v as u64),
                        DataType::Date32 => ScalarValue::Date32(v as i32),
                        DataType::TimestampMicros => ScalarValue::TimestampMicros(v as i64),
                        DataType::Decimal(p, s) => ScalarValue::Decimal128(v, *p, *s),
                        _ => exn::bail!(IoError::internal("Unsupported pushed extremum type")),
                    };
                    self.columns
                        .push(Vector::Flat(Vector::new_constant(scalar, 1).to_flat()));
                }
            }
        }
        Ok(())
    }

    /// Appends a single-column scalar partial state (`CountI64` or `MinMaxScalar`), validating
    /// that `value` matches the next field in `partial_schema`.
    pub fn push_scalar(&mut self, state_kind: &ScanAggStateKind, value: ScalarValue) -> Option<()> {
        let expected_type = match state_kind {
            ScanAggStateKind::CountI64 => &DataType::Int64,
            ScanAggStateKind::MinMaxScalar { output_type } => output_type,
            _ => return None,
        };
        let field = self.partial_schema.fields.get(self.columns.len())?;
        if value.data_type() != *expected_type || field.data_type != *expected_type {
            return None;
        }
        self.columns.push(Vector::new_constant(value, 1));
        Some(())
    }

    /// Builds an empty (zero matching input rows) single-row partial aggregate state batch.
    pub fn build_empty(
        aggs: &[ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Result<RowVector, IoError> {
        let mut builder = Self::new(partial_schema);
        for spec in aggs {
            builder.push_accumulated(&spec.state_kind, 0, WideDecimalAccumulator::default())?;
        }
        builder.finish()
    }

    /// Finalizes the single-row partial-state [`RowVector`].
    pub fn finish(self) -> Result<RowVector, IoError> {
        RowVector::new_with_rows(self.partial_schema, self.columns, 1).map_err(IoError::from_vector)
    }
}
