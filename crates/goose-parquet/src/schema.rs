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
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::Vector;
use parquet::basic::ConvertedType;
use parquet::basic::LogicalType;
use parquet::basic::TimeUnit;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ParquetMetaData;
use parquet::schema::types::ColumnDescriptor;

pub fn parquet_schema_from_metadata(meta: &ParquetMetaData) -> exn::Result<Schema, IoError> {
    crate::variant::top_level_parquet_schema_lenient(meta).map(|(schema, _)| schema)
}

pub fn map_parquet_type(col: &ColumnDescriptor) -> exn::Result<DataType, IoError> {
    if let Some((data_type, _)) = annotated_scalar_layout(col)? {
        return Ok(data_type);
    }
    let typed = |physical, data_type| {
        validate_storage(col, physical, None)?;
        Ok(data_type)
    };
    if let Some(lt) = col.logical_type_ref() {
        return match lt {
            LogicalType::Decimal(d) => parquet_decimal_type(col, d.precision, d.scale),
            LogicalType::String => typed(PhysicalType::BYTE_ARRAY, DataType::Utf8),
            LogicalType::Json => typed(PhysicalType::BYTE_ARRAY, DataType::Variant),
            LogicalType::Date => typed(PhysicalType::INT32, DataType::Date32),
            LogicalType::Unknown => Ok(DataType::Null),
            LogicalType::Integer(int) => match (int.is_signed, int.bit_width) {
                (true, 8) => typed(PhysicalType::INT32, DataType::Int8),
                (true, 16) => typed(PhysicalType::INT32, DataType::Int16),
                (true, 32) => typed(PhysicalType::INT32, DataType::Int32),
                (true, 64) => typed(PhysicalType::INT64, DataType::Int64),
                (false, 8) => typed(PhysicalType::INT32, DataType::UInt8),
                (false, 16) => typed(PhysicalType::INT32, DataType::UInt16),
                (false, 32) => typed(PhysicalType::INT32, DataType::UInt32),
                (false, 64) => typed(PhysicalType::INT64, DataType::UInt64),
                _ => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Parquet integer width for column '{}'",
                    col.name(),
                ))),
            },
            other => Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Parquet logical type {other:?} for column '{}'",
                col.name()
            )))),
        };
    }
    match col.converted_type() {
        ConvertedType::DECIMAL => parquet_decimal_type(col, col.type_precision(), col.type_scale()),
        ConvertedType::UTF8 => typed(PhysicalType::BYTE_ARRAY, DataType::Utf8),
        ConvertedType::JSON => typed(PhysicalType::BYTE_ARRAY, DataType::Variant),
        ConvertedType::DATE => typed(PhysicalType::INT32, DataType::Date32),
        ConvertedType::INT_8 => typed(PhysicalType::INT32, DataType::Int8),
        ConvertedType::INT_16 => typed(PhysicalType::INT32, DataType::Int16),
        ConvertedType::INT_32 => typed(PhysicalType::INT32, DataType::Int32),
        ConvertedType::INT_64 => typed(PhysicalType::INT64, DataType::Int64),
        ConvertedType::UINT_8 => typed(PhysicalType::INT32, DataType::UInt8),
        ConvertedType::UINT_16 => typed(PhysicalType::INT32, DataType::UInt16),
        ConvertedType::UINT_32 => typed(PhysicalType::INT32, DataType::UInt32),
        ConvertedType::UINT_64 => typed(PhysicalType::INT64, DataType::UInt64),
        ConvertedType::NONE => match col.physical_type() {
            PhysicalType::BOOLEAN => Ok(DataType::Boolean),
            PhysicalType::INT32 => Ok(DataType::Int32),
            PhysicalType::INT64 => Ok(DataType::Int64),
            PhysicalType::INT96 => Ok(DataType::TimestampMicros),
            PhysicalType::FLOAT => Ok(DataType::Float32),
            PhysicalType::BYTE_ARRAY => Ok(DataType::Binary),
            PhysicalType::FIXED_LEN_BYTE_ARRAY if col.type_length() > 0 => Ok(DataType::Binary),
            PhysicalType::FIXED_LEN_BYTE_ARRAY => Err(IoError::data_corruption(format!(
                "Invalid fixed-length Parquet binary width for column '{}'",
                col.name()
            ))
            .into()),
            PhysicalType::DOUBLE => Ok(DataType::Float64),
        },
        other => Err(IoError::data_corruption(format!(
            "Unsupported Parquet converted type {other:?} for column '{}'",
            col.name()
        ))
        .into()),
    }
}

fn parquet_decimal_type(
    col: &ColumnDescriptor,
    precision: i32,
    scale: i32,
) -> exn::Result<DataType, IoError> {
    let data_type = goose_ir::decimal::decimal_type(precision, scale).map_err(|error| {
        IoError::data_corruption(format!(
            "Invalid Parquet decimal column '{}': {error}",
            col.name()
        ))
    })?;
    let length = col.type_length();
    let fits = match col.physical_type() {
        PhysicalType::INT32 => precision <= 9,
        PhysicalType::INT64 => precision <= 18,
        PhysicalType::BYTE_ARRAY => true,
        PhysicalType::FIXED_LEN_BYTE_ARRAY if (1..=16).contains(&length) => {
            // Every coefficient of the declared precision must fit in a signed value.
            10u128.pow(precision as u32) <= 1u128 << (length * 8 - 1)
        }
        _ => false,
    };
    if !fits {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Parquet storage for DECIMAL({precision},{scale}) column '{}'",
            col.name()
        )));
    }
    Ok(data_type)
}

fn validate_storage(
    col: &ColumnDescriptor,
    physical: PhysicalType,
    width: Option<i32>,
) -> exn::Result<(), IoError> {
    if col.physical_type() != physical || width.is_some_and(|len| col.type_length() != len) {
        let expected = match width {
            Some(len) => format!("{physical:?}({len})"),
            None => format!("{physical:?}"),
        };
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Parquet storage for column '{}': expected {expected} for its type annotation",
            col.name()
        )));
    }
    Ok(())
}

/// Parquet scalar storage that must be converted to its logical in-memory representation.
#[derive(Clone, Copy)]
pub enum ScalarEncoding {
    TimestampMillis,
    TimestampNanos,
    Int96,
    TimeMillis,
    TimeMicros,
    TimeNanos,
    Uuid,
    Float16,
}

fn annotated_scalar_layout(
    descr: &ColumnDescriptor,
) -> exn::Result<Option<(DataType, Option<ScalarEncoding>)>, IoError> {
    let timestamp = |unit| {
        let encoding = match unit {
            TimeUnit::MILLIS => Some(ScalarEncoding::TimestampMillis),
            TimeUnit::MICROS => None,
            TimeUnit::NANOS => Some(ScalarEncoding::TimestampNanos),
        };
        (
            DataType::TimestampMicros,
            encoding,
            PhysicalType::INT64,
            None,
        )
    };
    let time = |unit| {
        let (encoding, physical) = match unit {
            TimeUnit::MILLIS => (Some(ScalarEncoding::TimeMillis), PhysicalType::INT32),
            TimeUnit::MICROS => (Some(ScalarEncoding::TimeMicros), PhysicalType::INT64),
            TimeUnit::NANOS => (Some(ScalarEncoding::TimeNanos), PhysicalType::INT64),
        };
        (DataType::Int64, encoding, physical, None)
    };
    let (data_type, encoding, physical, width) = match descr.logical_type_ref() {
        Some(LogicalType::Timestamp(ts)) => timestamp(ts.unit),
        Some(LogicalType::Time(t)) => time(t.unit),
        Some(LogicalType::Uuid) => (
            DataType::Utf8,
            Some(ScalarEncoding::Uuid),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(16),
        ),
        Some(LogicalType::Float16) => (
            DataType::Float32,
            Some(ScalarEncoding::Float16),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(2),
        ),
        None => match descr.converted_type() {
            ConvertedType::TIMESTAMP_MILLIS => timestamp(TimeUnit::MILLIS),
            ConvertedType::TIMESTAMP_MICROS => timestamp(TimeUnit::MICROS),
            ConvertedType::TIME_MILLIS => time(TimeUnit::MILLIS),
            ConvertedType::TIME_MICROS => time(TimeUnit::MICROS),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    validate_storage(descr, physical, width)?;
    Ok(Some((data_type, encoding)))
}

pub fn scalar_encoding(descr: &ColumnDescriptor) -> exn::Result<Option<ScalarEncoding>, IoError> {
    if let Some((_, encoding)) = annotated_scalar_layout(descr)? {
        return Ok(encoding);
    }
    if descr.physical_type() == PhysicalType::INT96 && descr.logical_type_ref().is_none() {
        if descr.converted_type() != ConvertedType::NONE {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid converted type for Parquet INT96 column '{}'",
                descr.name()
            )));
        }
        return Ok(Some(ScalarEncoding::Int96));
    }
    Ok(None)
}

pub fn is_direct_fixed_storage(descr: &ColumnDescriptor, dt: &DataType) -> bool {
    matches!(scalar_encoding(descr), Ok(None))
        && matches!(
            (descr.physical_type(), dt),
            (PhysicalType::INT32, DataType::Int32 | DataType::Date32)
                | (
                    PhysicalType::INT64,
                    DataType::Int64 | DataType::TimestampMicros
                )
                | (PhysicalType::FLOAT, DataType::Float32)
                | (PhysicalType::DOUBLE, DataType::Float64)
        )
}

pub(crate) fn checked_timestamp_millis(value: i64) -> exn::Result<i64, IoError> {
    value.checked_mul(1_000).ok_or_else(|| {
        IoError::overflow("Parquet timestamp in milliseconds exceeds microsecond range").into()
    })
}

pub(crate) fn int96_to_micros(words: &[u32]) -> exn::Result<i64, IoError> {
    const NANOS_PER_DAY: u64 = 86_400_000_000_000;
    let [lo, hi, julian_day] = words else {
        exn::bail!(IoError::data_corruption("Invalid Parquet INT96 timestamp"));
    };
    let nanos = (u64::from(*hi) << 32) | u64::from(*lo);
    if nanos >= NANOS_PER_DAY {
        exn::bail!(IoError::data_corruption(
            "Invalid Parquet INT96 nanoseconds since midnight"
        ));
    }
    let value =
        (i128::from(*julian_day as i32) - 2_440_588) * 86_400_000_000 + i128::from(nanos / 1_000);
    i64::try_from(value)
        .map_err(|_| IoError::overflow("Parquet INT96 timestamp exceeds microsecond range").into())
}

/// Converts one PLAIN `INT96` value: nanoseconds since midnight, then the Julian day.
pub(crate) fn int96_bytes_to_micros(bytes: [u8; 12]) -> exn::Result<i64, IoError> {
    let (words, _) = bytes.as_chunks::<4>();
    int96_to_micros(&[
        u32::from_le_bytes(words[0]),
        u32::from_le_bytes(words[1]),
        u32::from_le_bytes(words[2]),
    ])
}

pub fn uuid_text(bytes: &[u8]) -> exn::Result<[u8; 36], IoError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    if bytes.len() != 16 {
        exn::bail!(IoError::data_corruption("Invalid Parquet UUID width"));
    }
    let mut out = [b'-'; 36];
    let mut position = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            position += 1;
        }
        out[position] = HEX[usize::from(byte >> 4)];
        out[position + 1] = HEX[usize::from(byte & 0x0f)];
        position += 2;
    }
    Ok(out)
}

pub(crate) fn float16_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits & 0x8000) << 16;
    let exponent = u32::from((bits >> 10) & 0x1f);
    let fraction = u32::from(bits & 0x03ff);
    let magnitude = match (exponent, fraction) {
        (0, 0) => 0,
        (0, _) => {
            let shift = fraction.leading_zeros() - 21;
            ((113 - shift) << 23) | (((fraction << shift) & 0x03ff) << 13)
        }
        (31, _) => 0x7f80_0000 | (fraction << 13),
        _ => ((exponent + 112) << 23) | (fraction << 13),
    };
    f32::from_bits(sign | magnitude)
}

pub const MICROS_PER_DAY: i64 = 86_400_000_000;
const SECS_PER_DAY: i64 = 86_400;
const MILLIS_PER_DAY: i64 = 86_400_000;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;

pub(crate) fn checked_time_secs(value: i64) -> exn::Result<i64, IoError> {
    if !(0..SECS_PER_DAY).contains(&value) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet TIME value ({value} s) out of range [0, {SECS_PER_DAY})"
        )));
    }
    Ok(value * 1_000_000)
}

pub(crate) fn checked_time_millis(value: i64) -> exn::Result<i64, IoError> {
    if !(0..MILLIS_PER_DAY).contains(&value) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet TIME_MILLIS value ({value} ms) out of range [0, {MILLIS_PER_DAY})"
        )));
    }
    Ok(value * 1_000)
}

pub(crate) fn checked_time_micros(value: i64) -> exn::Result<i64, IoError> {
    if !(0..MICROS_PER_DAY).contains(&value) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet TIME_MICROS value ({value} us) out of range [0, {MICROS_PER_DAY})"
        )));
    }
    Ok(value)
}

pub(crate) fn checked_time_nanos(value: i64) -> exn::Result<i64, IoError> {
    if !(0..NANOS_PER_DAY).contains(&value) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet TIME_NANOS value ({value} ns) out of range [0, {NANOS_PER_DAY})"
        )));
    }
    Ok(value / 1_000)
}

impl ScalarEncoding {
    pub fn width(self) -> usize {
        match self {
            Self::TimestampMillis | Self::TimestampNanos | Self::TimeMicros | Self::TimeNanos => 8,
            Self::Int96 => 12,
            Self::TimeMillis => 4,
            Self::Uuid => 16,
            Self::Float16 => 2,
        }
    }

    /// Logical Goose type produced by this converted Parquet encoding.
    #[inline]
    pub(crate) const fn target_type(self) -> DataType {
        match self {
            Self::TimestampMillis | Self::TimestampNanos | Self::Int96 => DataType::TimestampMicros,
            Self::TimeMillis | Self::TimeMicros | Self::TimeNanos => DataType::Int64,
            Self::Uuid => DataType::Utf8,
            Self::Float16 => DataType::Float32,
        }
    }

    /// Rejects incompatible requested types before converting stored lanes.
    #[inline]
    pub(crate) fn check_target_type(self, dt: &DataType) -> exn::Result<(), IoError> {
        let expected = self.target_type();
        if *dt != expected {
            exn::bail!(IoError::data_corruption(format!(
                "Parquet converted scalar type mismatch: expected {expected}, got {dt}"
            )));
        }
        Ok(())
    }

    /// Microseconds of one stored temporal value, since the epoch or since midnight.
    #[inline]
    pub(crate) fn micros(self, value: i64) -> exn::Result<i64, IoError> {
        match self {
            Self::TimestampMillis => checked_timestamp_millis(value),
            Self::TimestampNanos => Ok(value.div_euclid(1_000)),
            Self::TimeMillis => checked_time_millis(value),
            Self::TimeMicros => checked_time_micros(value),
            Self::TimeNanos => checked_time_nanos(value),
            Self::Int96 | Self::Uuid | Self::Float16 => exn::bail!(IoError::data_corruption(
                "Unexpected Parquet temporal encoding"
            )),
        }
    }

    pub fn decode_i64(self, value: i64) -> exn::Result<ScalarValue, IoError> {
        let micros = self.micros(value)?;
        Ok(match self {
            Self::TimestampMillis | Self::TimestampNanos => ScalarValue::TimestampMicros(micros),
            _ => ScalarValue::Int64(micros),
        })
    }

    pub fn decode(self, bytes: &[u8]) -> exn::Result<ScalarValue, IoError> {
        let width = || IoError::data_corruption("Invalid converted Parquet scalar width");
        macro_rules! lane {
            () => {
                bytes.try_into().map_err(|_| width())?
            };
        }
        Ok(match self {
            Self::TimestampMillis | Self::TimestampNanos | Self::TimeMicros | Self::TimeNanos => {
                self.decode_i64(i64::from_le_bytes(lane!()))?
            }
            Self::TimeMillis => self.decode_i64(i64::from(i32::from_le_bytes(lane!())))?,
            Self::Int96 => ScalarValue::TimestampMicros(int96_bytes_to_micros(lane!())?),
            Self::Uuid => {
                if bytes.len() != self.width() {
                    exn::bail!(width());
                }
                ScalarValue::Utf8(
                    String::from_utf8(uuid_text(bytes)?.to_vec()).expect("hex is ASCII"),
                )
            }
            Self::Float16 => ScalarValue::Float32(float16_to_f32(u16::from_le_bytes(lane!()))),
        })
    }
}

/// Wraps microsecond lanes in the logical type of a converted temporal column.
pub(crate) fn micros_vector(
    dt: &DataType,
    values: AlignedBuffer<i64>,
    nulls: Option<Bitmap>,
) -> exn::Result<Vector, IoError> {
    Ok(Vector::Flat(match dt {
        DataType::TimestampMicros => FlatVector::TimestampMicros { values, nulls },
        DataType::Int64 => FlatVector::Int64 { values, nulls },
        other => exn::bail!(IoError::data_corruption(format!(
            "Parquet temporal storage cannot decode to {other}"
        ))),
    }))
}
