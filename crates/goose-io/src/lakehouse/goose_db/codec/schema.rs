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

//! Engine IR (`Schema`, `Field`, `DataType`, `ScalarValue`, `ParquetEncoderProfile`) bridge to
//! standalone `goose_format` schema, scalar, and profile types.

use std::collections::BTreeMap;
use std::collections::HashSet;

use exn::Result;
use goose_format::EncoderProfile as FormatEncoderProfile;
use goose_format::paged::PagedColumnMeta;
use goose_format::schema::FormatScalar;
use goose_format::schema::GooseField;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::GooseSchema;
use goose_format::schema::PhysicalType;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::IoError;
use crate::adaptive_encoder::EncoderProfile as IrEncoderProfile;
use crate::goose_db::codec::error::FormatResultExt as _;

/// Canonical minimal 64-bit physical type chosen for an IR `DataType` on `.goose` disk.
#[inline]
pub fn physical_type_for_ir(dt: &DataType) -> PhysicalType {
    match dt {
        DataType::Null => PhysicalType::Null,
        DataType::Boolean => PhysicalType::Boolean,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::Date32
        | DataType::TimestampMicros => PhysicalType::Int64,
        DataType::UInt64 => PhysicalType::UInt64,
        DataType::Float32 | DataType::Float64 => PhysicalType::Float64,
        DataType::Decimal(p, _) if *p <= DataType::MAX_NARROW_DECIMAL_PRECISION => {
            PhysicalType::Int64
        }
        DataType::Decimal(_, _) => PhysicalType::Int128,
        DataType::Binary | DataType::Utf8 | DataType::Variant => PhysicalType::Binary,
        _ => unreachable!("unsupported DataType: {dt:?}"),
    }
}

pub fn goose_field_from_ir(id: u32, f: &Field) -> GooseField {
    let physical_type = physical_type_for_ir(&f.data_type);
    let logical_type = match f.data_type {
        DataType::Int8 => GooseLogicalType::Int {
            bit_width: 8,
            is_signed: true,
        },
        DataType::Int16 => GooseLogicalType::Int {
            bit_width: 16,
            is_signed: true,
        },
        DataType::Int32 => GooseLogicalType::Int {
            bit_width: 32,
            is_signed: true,
        },
        DataType::UInt8 => GooseLogicalType::Int {
            bit_width: 8,
            is_signed: false,
        },
        DataType::UInt16 => GooseLogicalType::Int {
            bit_width: 16,
            is_signed: false,
        },
        DataType::UInt32 => GooseLogicalType::Int {
            bit_width: 32,
            is_signed: false,
        },
        DataType::Float32 => GooseLogicalType::Float { bit_width: 32 },
        DataType::Utf8 => GooseLogicalType::Utf8,
        DataType::Date32 => GooseLogicalType::Date,
        DataType::TimestampMicros => GooseLogicalType::Timestamp { timezone: None },
        DataType::Decimal(precision, scale) => GooseLogicalType::Decimal { precision, scale },
        DataType::Variant => GooseLogicalType::Variant,
        _ => GooseLogicalType::None,
    };
    GooseField {
        id,
        name: f.name.clone(),
        physical_type,
        logical_type,
        nullable: f.nullable,
        metadata: BTreeMap::new(),
    }
}

pub fn goose_schema_from_ir(schema: &Schema) -> GooseSchema {
    let fields = schema
        .fields
        .iter()
        .enumerate()
        .map(|(idx, f)| goose_field_from_ir((idx + 1) as u32, f))
        .collect();
    GooseSchema {
        fields,
        metadata: BTreeMap::new(),
    }
}

/// Builds the schema of `schema` with caller-assigned field IDs, such as Apache Iceberg field
/// IDs, so readers can resolve renamed and reordered columns by ID.
pub fn goose_schema_from_ir_with_field_ids(
    schema: &Schema,
    field_ids: &[i32],
) -> Result<GooseSchema, IoError> {
    if field_ids.len() != schema.len() {
        exn::bail!(IoError::internal(format!(
            "Expected {} Goose field IDs, got {}",
            schema.len(),
            field_ids.len()
        )));
    }
    let mut out = goose_schema_from_ir(schema);
    let mut seen = HashSet::with_capacity(field_ids.len());
    for (field, &id) in out.fields.iter_mut().zip(field_ids) {
        field.id = u32::try_from(id)
            .ok()
            .filter(|&id| id != 0 && seen.insert(id))
            .ok_or_else(|| {
                IoError::invalid_sql(format!("Invalid or duplicate Goose field id {id}"))
            })?;
    }
    Ok(out)
}

fn plain_physical_into_ir(pt: PhysicalType) -> Result<DataType, IoError> {
    Ok(match pt {
        PhysicalType::Null => DataType::Null,
        PhysicalType::Boolean => DataType::Boolean,
        PhysicalType::Int64 => DataType::Int64,
        PhysicalType::UInt64 => DataType::UInt64,
        PhysicalType::Float64 => DataType::Float64,
        PhysicalType::Binary => DataType::Binary,
        PhysicalType::Int128 => exn::bail!(IoError::data_corruption(
            "Unsupported standalone Goose physical type Int128 without Decimal logical type"
        )),
    })
}

pub fn goose_field_to_ir(field: &GooseField) -> Result<Field, IoError> {
    field.validate().into_io()?;
    let dt = match &field.logical_type {
        GooseLogicalType::None | GooseLogicalType::Extension { .. } => {
            plain_physical_into_ir(field.physical_type)?
        }
        GooseLogicalType::Int {
            bit_width,
            is_signed,
        } => match (*bit_width, *is_signed) {
            (8, true) => DataType::Int8,
            (16, true) => DataType::Int16,
            (32, true) => DataType::Int32,
            (64, true) => DataType::Int64,
            (8, false) => DataType::UInt8,
            (16, false) => DataType::UInt16,
            (32, false) => DataType::UInt32,
            (64, false) => DataType::UInt64,
            (w, s) => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose LogicalInt width={w} signed={s}"
            ))),
        },
        GooseLogicalType::Float { bit_width } => match *bit_width {
            32 => DataType::Float32,
            64 => DataType::Float64,
            w => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose LogicalFloat width={w}"
            ))),
        },
        GooseLogicalType::Utf8 => DataType::Utf8,
        GooseLogicalType::Date => DataType::Date32,
        GooseLogicalType::Timestamp { .. } => DataType::TimestampMicros,
        GooseLogicalType::Decimal { precision, scale } => DataType::Decimal(*precision, *scale),
        GooseLogicalType::Variant => DataType::Variant,
        GooseLogicalType::List => exn::bail!(IoError::data_corruption(
            "Unsupported Goose nested type List"
        )),
        GooseLogicalType::Struct => exn::bail!(IoError::data_corruption(
            "Unsupported Goose nested type Struct"
        )),
        GooseLogicalType::Map => exn::bail!(IoError::data_corruption(
            "Unsupported Goose nested type Map"
        )),
    };
    Ok(Field::new(field.name.clone(), dt, field.nullable))
}

pub fn goose_schema_to_ir(schema: &GooseSchema) -> Result<Schema, IoError> {
    schema.validate().into_io()?;
    let fields = schema
        .fields
        .iter()
        .map(goose_field_to_ir)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

pub fn format_scalar_to_ir(s: FormatScalar) -> ScalarValue {
    match s {
        FormatScalar::Boolean(v) => ScalarValue::Boolean(v),
        FormatScalar::Int8(v) => ScalarValue::Int8(v),
        FormatScalar::Int16(v) => ScalarValue::Int16(v),
        FormatScalar::Int32(v) => ScalarValue::Int32(v),
        FormatScalar::Int64(v) => ScalarValue::Int64(v),
        FormatScalar::UInt8(v) => ScalarValue::UInt8(v),
        FormatScalar::UInt16(v) => ScalarValue::UInt16(v),
        FormatScalar::UInt32(v) => ScalarValue::UInt32(v),
        FormatScalar::UInt64(v) => ScalarValue::UInt64(v),
        FormatScalar::Float32(v) => ScalarValue::Float32(v),
        FormatScalar::Float64(v) => ScalarValue::Float64(v),
        FormatScalar::Date32(v) => ScalarValue::Date32(v),
        FormatScalar::TimestampMicros(v) => ScalarValue::TimestampMicros(v),
        FormatScalar::Decimal128(v, p, sc) => ScalarValue::Decimal128(v, p, sc),
        FormatScalar::Utf8(v) => ScalarValue::Utf8(v),
        FormatScalar::Binary(v) => ScalarValue::Binary(v),
    }
}

pub fn ir_scalar_to_format(s: &ScalarValue) -> Option<FormatScalar> {
    Some(match s {
        ScalarValue::Boolean(v) => FormatScalar::Boolean(*v),
        ScalarValue::Int8(v) => FormatScalar::Int8(*v),
        ScalarValue::Int16(v) => FormatScalar::Int16(*v),
        ScalarValue::Int32(v) => FormatScalar::Int32(*v),
        ScalarValue::Int64(v) => FormatScalar::Int64(*v),
        ScalarValue::UInt8(v) => FormatScalar::UInt8(*v),
        ScalarValue::UInt16(v) => FormatScalar::UInt16(*v),
        ScalarValue::UInt32(v) => FormatScalar::UInt32(*v),
        ScalarValue::UInt64(v) => FormatScalar::UInt64(*v),
        ScalarValue::Float32(v) => FormatScalar::Float32(*v),
        ScalarValue::Float64(v) => FormatScalar::Float64(*v),
        ScalarValue::Date32(v) => FormatScalar::Date32(*v),
        ScalarValue::TimestampMicros(v) => FormatScalar::TimestampMicros(*v),
        ScalarValue::Decimal128(v, p, sc) => FormatScalar::Decimal128(*v, *p, *sc),
        ScalarValue::Utf8(v) => FormatScalar::Utf8(v.clone()),
        ScalarValue::Binary(v) => FormatScalar::Binary(v.clone()),
        ScalarValue::Null(_) | ScalarValue::Variant(_) => return None,
        _ => return None,
    })
}

#[inline]
pub fn format_profile_from_ir(p: IrEncoderProfile) -> FormatEncoderProfile {
    match p {
        IrEncoderProfile::FastQuery => FormatEncoderProfile::FastQuery,
        IrEncoderProfile::Balanced => FormatEncoderProfile::Balanced,
        IrEncoderProfile::CompactArchive => FormatEncoderProfile::CompactArchive,
    }
}

#[inline]
pub fn ir_profile_from_format(p: FormatEncoderProfile) -> IrEncoderProfile {
    match p {
        FormatEncoderProfile::FastQuery => IrEncoderProfile::FastQuery,
        FormatEncoderProfile::Balanced => IrEncoderProfile::Balanced,
        FormatEncoderProfile::CompactArchive => IrEncoderProfile::CompactArchive,
    }
}

pub fn fixed_bytes(ty: &DataType, rows: usize) -> usize {
    match ty {
        DataType::Null => 0,
        DataType::Boolean => rows.div_ceil(8),
        DataType::Int32 | DataType::Date32 | DataType::Float32 => rows.saturating_mul(4),
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 | DataType::Variant => {
            rows.saturating_mul(8)
        }
        DataType::Decimal(_, _) | DataType::Utf8 | DataType::Binary => rows.saturating_mul(16),
        _ => rows.saturating_mul(ty.nominal_byte_width()),
    }
}

/// Extension method checking whether a paged column chunk stores an IR `Decimal` in `Int64`.
pub trait PagedColumnMetaExt {
    fn is_narrow_decimal(&self, dt: &DataType) -> bool;
}

impl PagedColumnMetaExt for PagedColumnMeta {
    #[inline]
    fn is_narrow_decimal(&self, dt: &DataType) -> bool {
        matches!(dt, DataType::Decimal(..)) && self.physical_type == PhysicalType::Int64
    }
}
