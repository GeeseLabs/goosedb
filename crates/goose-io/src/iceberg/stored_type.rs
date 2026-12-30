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

//! Iceberg primitive types whose stored values differ from their execution type.
//!
//! A `uuid` executes as canonical lowercase text, whose order equals the order of its 16
//! big-endian bytes. A `fixed[L]` executes as binary of exactly `L` bytes. Nanosecond
//! timestamps execute in microseconds, rounded down. Rounding is monotone, so rounded bounds
//! still contain every rounded value of the file.

use goose_ir::DataType;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_parquet::schema::uuid_text;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::basic::LogicalType;
use parquet::basic::Type as PhysicalType;
use parquet::schema::types::ColumnDescriptor;

use crate::IoError;
use crate::iceberg::manifest::decode_iceberg_bound;
use crate::iceberg::manifest::encode_iceberg_bound;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::partition::transform_value;
use crate::parquet_reader::map_parquet_type;

const NANOS_PER_MICRO: i64 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoredType {
    Uuid,
    Fixed(usize),
    TimestampNanos { utc: bool },
}

impl StoredType {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        match name.as_str() {
            "uuid" => Some(Self::Uuid),
            "timestamp_ns" => Some(Self::TimestampNanos { utc: false }),
            "timestamptz_ns" => Some(Self::TimestampNanos { utc: true }),
            _ => {
                let width = name.strip_prefix("fixed[")?.strip_suffix(']')?;
                let width: i32 = width.trim().parse().ok()?;
                usize::try_from(width)
                    .ok()
                    .filter(|&n| n > 0)
                    .map(Self::Fixed)
            }
        }
    }

    pub(crate) fn execution_type(self) -> DataType {
        match self {
            Self::Uuid => DataType::Utf8,
            Self::Fixed(_) => DataType::Binary,
            Self::TimestampNanos { .. } => DataType::TimestampMicros,
        }
    }

    pub(crate) fn name(self) -> String {
        match self {
            Self::Uuid => "uuid".into(),
            Self::Fixed(width) => format!("fixed[{width}]"),
            Self::TimestampNanos { utc: false } => "timestamp_ns".into(),
            Self::TimestampNanos { utc: true } => "timestamptz_ns".into(),
        }
    }

    /// Decodes a stored value, or `None` when its length does not match the type.
    pub(crate) fn decode(self, bytes: &[u8]) -> Option<ScalarValue> {
        match self {
            Self::Uuid => {
                let text = uuid_text(bytes).ok()?;
                String::from_utf8(text.to_vec()).ok().map(ScalarValue::Utf8)
            }
            Self::Fixed(width) => {
                (bytes.len() == width).then(|| ScalarValue::Binary(bytes.to_vec()))
            }
            Self::TimestampNanos { .. } => {
                let nanos = i64::from_le_bytes(bytes.try_into().ok()?);
                Some(ScalarValue::TimestampMicros(nanos_to_micros(nanos)))
            }
        }
    }

    /// Encodes an execution value, or `None` when the type cannot store it.
    pub(crate) fn encode(self, value: &ScalarValue) -> Option<Vec<u8>> {
        match (self, value) {
            (Self::Uuid, ScalarValue::Utf8(text)) => parse_uuid(text).map(|id| id.to_vec()),
            (Self::Fixed(width), ScalarValue::Binary(bytes)) => {
                (bytes.len() == width).then(|| bytes.clone())
            }
            (Self::TimestampNanos { .. }, ScalarValue::TimestampMicros(micros)) => {
                Some(micros_to_nanos(*micros)?.to_le_bytes().to_vec())
            }
            _ => None,
        }
    }

    /// Checks the storage of a data file column. Writers that predate the UUID annotation
    /// store plain 16-byte values, which decode as binary.
    fn check_column(self, column: &ColumnDescriptor) -> exn::Result<DataType, IoError> {
        let file_type = map_parquet_type(column)?;
        let is_bytes = |width: usize| {
            column.physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
                && usize::try_from(column.type_length()) == Ok(width)
        };
        let valid = match self {
            Self::Uuid => is_bytes(16) && matches!(file_type, DataType::Utf8 | DataType::Binary),
            Self::Fixed(width) => is_bytes(width) && file_type == DataType::Binary,
            Self::TimestampNanos { .. } => file_type == DataType::TimestampMicros,
        };
        if !valid {
            exn::bail!(IoError::data_corruption(format!(
                "Incompatible Parquet storage {:?}({}) for Iceberg column '{}' of type {}",
                column.physical_type(),
                column.type_length(),
                column.name(),
                self.name(),
            )));
        }
        Ok(file_type)
    }

    /// The annotation of a column this engine stages for a table.
    pub(crate) fn is_staged_as(self, column: &ColumnDescriptor) -> bool {
        self.check_column(column).is_ok()
            && match self {
                Self::Uuid => column.logical_type_ref() == Some(&LogicalType::Uuid),
                Self::Fixed(_) => column.logical_type_ref().is_none(),
                Self::TimestampNanos { utc } => {
                    column.logical_type_ref()
                        == Some(&LogicalType::timestamp(
                            utc,
                            parquet::basic::TimeUnit::NANOS,
                        ))
                }
            }
    }

    /// Rejects values the type cannot store and rewrites UUID text to its canonical form.
    /// Returns `None` when the column needs no change.
    fn conform(self, name: &str, column: &Vector) -> exn::Result<Option<Vector>, IoError> {
        let mut rewritten: Option<Vec<ScalarValue>> = None;
        for row in 0..column.len() {
            let value = column.get_scalar(row);
            if value.is_null() {
                continue;
            }
            let canonical = self
                .encode(&value)
                .and_then(|bytes| self.decode(&bytes))
                .ok_or_else(|| {
                    IoError::invalid_sql(format!(
                        "Value {value} is not valid for Iceberg column '{name}' of type {}",
                        self.name()
                    ))
                })?;
            if canonical != value {
                rewritten.get_or_insert_with(|| {
                    (0..column.len())
                        .map(|row| column.get_scalar(row))
                        .collect()
                })[row] = canonical;
            }
        }
        rewritten
            .map(|values| Vector::from_scalars(&self.execution_type(), &values))
            .transpose()
            .map_err(IoError::from_vector)
    }
}

/// Parses the hyphenated form of a UUID in either case.
pub(crate) fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let text = text.as_bytes();
    if text.len() != 36 {
        return None;
    }
    let mut out = [0u8; 16];
    let mut digits = 0;
    for (index, &byte) in text.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return None;
            }
            continue;
        }
        let digit = char::from(byte).to_digit(16)? as u8;
        out[digits / 2] = (out[digits / 2] << 4) | digit;
        digits += 1;
    }
    Some(out)
}

pub(crate) fn nanos_to_micros(nanos: i64) -> i64 {
    nanos.div_euclid(NANOS_PER_MICRO)
}

pub(crate) fn micros_to_nanos(micros: i64) -> Option<i64> {
    micros.checked_mul(NANOS_PER_MICRO)
}

pub trait IcebergBounds {
    fn decode_bound(&self, bytes: &[u8], dt: &DataType) -> Option<ScalarValue>;
    fn encode_bound(&self, value: &ScalarValue, upper: bool) -> Option<Vec<u8>>;
}
impl IcebergBounds for IcebergField {
    /// Decodes a manifest bound of this field into the execution type `dt`.
    fn decode_bound(&self, bytes: &[u8], dt: &DataType) -> Option<ScalarValue> {
        match self.stored_type() {
            Some(stored) => stored.decode(bytes),
            None => decode_iceberg_bound(bytes, dt),
        }
    }

    /// Encodes an inclusive manifest bound of this field. A staged file can hold nanoseconds
    /// that its microsecond statistics dropped, so an upper bound covers the whole microsecond.
    fn encode_bound(&self, value: &ScalarValue, upper: bool) -> Option<Vec<u8>> {
        match (self.stored_type(), value) {
            (Some(StoredType::TimestampNanos { .. }), ScalarValue::TimestampMicros(micros)) => {
                let nanos = goose_iceberg_spec::timestamp_micros_to_nanos_bound(*micros, upper);
                Some(nanos.to_le_bytes().to_vec())
            }
            (Some(stored), value) => stored.encode(value),
            (None, value) => encode_iceberg_bound(value),
        }
    }
}

pub(crate) trait StoredFieldExt {
    fn stored_type(&self) -> Option<StoredType>;
    fn supports_transform(&self, transform: PartitionTransform) -> bool;
}
impl StoredFieldExt for IcebergField {
    fn stored_type(&self) -> Option<StoredType> {
        StoredType::parse(self.ty.as_primitive()?)
    }

    /// Whether the Iceberg specification defines `transform` for this field.
    fn supports_transform(&self, transform: PartitionTransform) -> bool {
        !matches!(transform, PartitionTransform::Truncate(_))
            || (self.stored_type().is_none() && self.ty.as_primitive() != Some("time"))
    }
}

/// The execution type a data file column decodes to. It must read as, or promote to,
/// `target`.
pub(crate) fn check_parquet_column(
    column: &ColumnDescriptor,
    field: &IcebergField,
    target: &DataType,
) -> exn::Result<DataType, IoError> {
    if let Some(stored) = field.stored_type() {
        return stored.check_column(column);
    }
    let file_type = map_parquet_type(column)?;
    crate::iceberg::reader::evolution::validate_iceberg_type_compat(
        &file_type,
        target,
        &field.name,
    )?;
    Ok(file_type)
}

/// Applies a partition transform to the execution value of a source of type `stored`.
/// Buckets hash the 16 bytes of a UUID, and nanosecond timestamps in microseconds.
pub(crate) fn transform_stored_value(
    stored: Option<StoredType>,
    transform: PartitionTransform,
    value: ScalarValue,
) -> exn::Result<ScalarValue, IoError> {
    let value = match (stored, transform, value) {
        (Some(StoredType::Uuid), PartitionTransform::Bucket(_), ScalarValue::Utf8(text)) => {
            let id = parse_uuid(&text).ok_or_else(|| {
                IoError::invalid_sql(format!("Invalid UUID '{text}' in Iceberg partition"))
            })?;
            ScalarValue::Binary(id.to_vec())
        }
        (Some(stored), PartitionTransform::Truncate(_), _) => {
            exn::bail!(IoError::invalid_sql(format!(
                "Iceberg partition transform {transform} does not support {}",
                stored.name()
            )))
        }
        (_, _, value) => value,
    };
    transform_value(transform, value)
}

/// Validates the columns of a batch whose Iceberg type is narrower than its execution type.
pub(crate) fn conform_batch(
    fields: &[IcebergField],
    stored: &[Option<StoredType>],
    batch: RowVector,
) -> exn::Result<RowVector, IoError> {
    let mut changed = Vec::new();
    for (index, (field, stored)) in fields.iter().zip(stored).enumerate() {
        if let Some(stored) = stored
            && let Some(column) = stored.conform(&field.name, batch.column(index))?
        {
            changed.push((index, column));
        }
    }
    if changed.is_empty() {
        return Ok(batch);
    }
    let rows = batch.num_rows;
    let mut columns = batch.columns.clone();
    for (index, column) in changed {
        columns[index] = column;
    }
    RowVector::new_with_rows(batch.schema, columns, rows).map_err(IoError::from_vector)
}
