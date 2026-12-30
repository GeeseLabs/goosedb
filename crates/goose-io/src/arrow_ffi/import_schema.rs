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

//! Apache Arrow C Data Interface schema metadata and format-string parsing.

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::arrow_ffi::ARROW_FLAG_NULLABLE;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::VARIANT_EXTENSION_NAME;
use crate::arrow_ffi::import_nested as nested;
use crate::arrow_ffi::raw::ArrowSchemaView;

#[derive(Debug, Clone)]
pub(crate) enum ImportedColKind {
    Nested(nested::Layout),
    Dictionary { index: Box<Self>, values: Box<Self> },
    Boolean,
    Int8,
    Int16,
    Int32,
    UInt8,
    UInt16,
    UInt32,
    Int64,
    UInt64,
    Binary,
    LargeBinary,
    View { binary: bool, variant: bool },
    FixedBinary(usize),
    Float16,
    Date64,
    Ticks { narrow: bool, scale: i64, div: i64 },
    Float32,
    Float64,
    Date32,
    Timestamp { unit_scale_to_micros: i64, div: i64 },
    Decimal128 { precision: u8, scale: i8 },
    Utf8,
    LargeUtf8,
    VariantJsonUtf8,
    VariantJsonLargeUtf8,
    Null,
}

impl ImportedColKind {
    fn is_index_integer(&self) -> bool {
        matches!(
            self,
            Self::Int8
                | Self::Int16
                | Self::Int32
                | Self::Int64
                | Self::UInt8
                | Self::UInt16
                | Self::UInt32
                | Self::UInt64
        )
    }

    pub(crate) fn is_map_key(&self) -> bool {
        match self {
            Self::Dictionary { values, .. } => values.is_map_key(),
            Self::Utf8
            | Self::LargeUtf8
            | Self::View {
                binary: false,
                variant: false,
            } => true,
            kind => kind.is_index_integer(),
        }
    }

    pub(crate) fn data_type(&self) -> DataType {
        match self {
            Self::Nested(_) => DataType::Variant,
            Self::Dictionary { values, .. } => values.data_type(),
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::View { variant: true, .. } => DataType::Variant,
            Self::View { binary: false, .. } => DataType::Utf8,
            Self::FixedBinary(_)
            | Self::View { binary: true, .. }
            | Self::Binary
            | Self::LargeBinary => DataType::Binary,
            Self::Int32 => DataType::Int32,
            Self::Ticks { .. } | Self::Int64 => DataType::Int64,
            Self::Float16 | Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Date64 | Self::Date32 => DataType::Date32,
            Self::Timestamp { .. } => DataType::TimestampMicros,
            Self::Decimal128 { precision, scale } => DataType::Decimal(*precision, *scale),
            Self::Utf8 | Self::LargeUtf8 => DataType::Utf8,
            Self::VariantJsonUtf8 | Self::VariantJsonLargeUtf8 => DataType::Variant,
            Self::Null => DataType::Null,
        }
    }
}

fn parse_arrow_field_format(
    fmt: &str,
    metadata: &[(String, String)],
) -> exn::Result<ImportedColKind, IoError> {
    let is_variant_ext = metadata
        .iter()
        .any(|(k, v)| k == ARROW_EXTENSION_NAME_KEY && v == VARIANT_EXTENSION_NAME);
    match fmt {
        "vu" | "vz" => Ok(ImportedColKind::View {
            binary: fmt == "vz",
            variant: fmt == "vu" && is_variant_ext,
        }),
        "tdm" => Ok(ImportedColKind::Date64),
        "e" => Ok(ImportedColKind::Float16),
        "tts" | "ttm" | "ttu" | "ttn" | "tDs" | "tDm" | "tDu" | "tDn" => {
            let (scale, div) = match fmt.as_bytes()[2] {
                b's' => (1_000_000, 1),
                b'm' => (1000, 1),
                b'u' => (1, 1),
                _ => (1, 1000),
            };
            Ok(ImportedColKind::Ticks {
                narrow: matches!(fmt, "tts" | "ttm"),
                scale,
                div,
            })
        }
        s if s.starts_with("w:") => Ok(ImportedColKind::FixedBinary(
            s[2..]
                .parse::<u32>()
                .map_err(|_| IoError::data_corruption("Invalid fixed binary width"))?
                as usize,
        )),
        "b" => Ok(ImportedColKind::Boolean),
        "c" => Ok(ImportedColKind::Int8),
        "s" => Ok(ImportedColKind::Int16),
        "i" => Ok(ImportedColKind::Int32),
        "C" => Ok(ImportedColKind::UInt8),
        "S" => Ok(ImportedColKind::UInt16),
        "I" => Ok(ImportedColKind::UInt32),
        "l" => Ok(ImportedColKind::Int64),
        "L" => Ok(ImportedColKind::UInt64),
        "z" => Ok(ImportedColKind::Binary),
        "Z" => Ok(ImportedColKind::LargeBinary),
        "f" => Ok(ImportedColKind::Float32),
        "g" => Ok(ImportedColKind::Float64),
        "tdD" => Ok(ImportedColKind::Date32),
        "n" => Ok(ImportedColKind::Null),
        "u" => Ok(if is_variant_ext {
            ImportedColKind::VariantJsonUtf8
        } else {
            ImportedColKind::Utf8
        }),
        "U" => Ok(if is_variant_ext {
            ImportedColKind::VariantJsonLargeUtf8
        } else {
            ImportedColKind::LargeUtf8
        }),
        s if s.starts_with("tsu:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1,
            div: 1,
        }),
        s if s.starts_with("tsm:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1_000,
            div: 1,
        }),
        s if s.starts_with("tss:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1_000_000,
            div: 1,
        }),
        s if s.starts_with("tsn:") => Ok(ImportedColKind::Timestamp {
            unit_scale_to_micros: 1,
            div: 1_000,
        }),
        s if s.starts_with("d:") => {
            let parts: Vec<&str> = s[2..].split(',').collect();
            if parts.len() != 2 && parts.len() != 3 {
                exn::bail!(IoError::data_corruption(format!(
                    "Invalid Arrow decimal format string '{s}'"
                )));
            }
            if parts.len() == 3 && parts[2] != "128" {
                exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Arrow decimal bitwidth in '{s}' (only 128-bit supported)"
                )));
            }
            let p: u8 = parts[0].parse().map_err(|_| {
                IoError::data_corruption(format!("Invalid Arrow decimal precision in '{s}'"))
            })?;
            let sc: i8 = parts[1].parse().map_err(|_| {
                IoError::data_corruption(format!("Invalid Arrow decimal scale in '{s}'"))
            })?;
            goose_ir::decimal::decimal_type(p.into(), sc.into()).map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Arrow decimal({p},{sc}): {e}"
                )))
            })?;
            Ok(ImportedColKind::Decimal128 {
                precision: p,
                scale: sc,
            })
        }
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Arrow C Data Interface format string '{other}'"
        )))),
    }
}

pub(crate) fn column_kind(
    field: ArrowSchemaView<'_>,
    depth: usize,
) -> exn::Result<ImportedColKind, IoError> {
    if depth > 64 {
        exn::bail!(IoError::data_corruption(
            "Invalid or over-nested Arrow field"
        ));
    }
    let fmt = field.format;
    let kind = match nested::Layout::parse(fmt, field, depth)? {
        Some(layout) => ImportedColKind::Nested(layout),
        None => parse_arrow_field_format(fmt, &field.metadata()?)?,
    };
    if let Some(dictionary) = field.dictionary()? {
        if !kind.is_index_integer() {
            exn::bail!(IoError::data_corruption(
                "Arrow dictionary indices must be integers"
            ));
        }
        return Ok(ImportedColKind::Dictionary {
            index: Box::new(kind),
            values: Box::new(column_kind(dictionary, depth + 1)?),
        });
    }
    Ok(kind)
}

/// # Safety
/// The schema tree must meet the requirements of [`import_arrow_schema`].
pub(crate) unsafe fn import_arrow_schema_internal(
    schema: &ArrowSchema,
    named_parameters: bool,
) -> exn::Result<(Schema, Vec<ImportedColKind>), IoError> {
    // SAFETY: The caller borrows the complete schema tree for this call.
    let schema = unsafe { ArrowSchemaView::new(schema)? };
    let root_fmt = schema.format;
    if root_fmt != "+s" {
        exn::bail!(IoError::data_corruption(format!(
            "Expected Arrow struct schema '+s', got '{root_fmt}'"
        )));
    }
    let mut fields = Vec::new();
    let mut kinds = Vec::new();
    for (i, child) in schema.children().enumerate() {
        let child = child?;
        let dictionary = child.has_dictionary();
        if named_parameters && (dictionary || child.children().len() != 0 || child.name.is_none()) {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameters require named scalar fields without dictionaries"
            ));
        }
        let name = child.name.map_or_else(|| format!("col_{i}"), str::to_owned);
        if named_parameters && name.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameter field names must not be empty"
            ));
        }
        let kind = column_kind(child, 0)?;
        let nullable = ((schema.flags() | child.flags()) & ARROW_FLAG_NULLABLE) != 0 || dictionary;
        fields.push(Field::new(name, kind.data_type(), nullable));
        kinds.push(kind);
    }
    Ok((Schema::new(fields), kinds))
}

/// Imports an Apache Arrow C [`ArrowSchema`] (`+s` struct) into a Goose [`Schema`].
///
/// # Safety
/// Throughout the call, each non-null child or dictionary must point to a live schema
/// satisfying this same contract. Non-null child arrays must cover `n_children` pointers,
/// names and formats must be NUL-terminated, and metadata must be readable through its
/// declared key/value pairs or the first negative length.
pub unsafe fn import_arrow_schema(schema: &ArrowSchema) -> exn::Result<Schema, IoError> {
    // SAFETY: The caller guarantees the schema tree remains readable.
    Ok(unsafe { import_arrow_schema_internal(schema, false)? }.0)
}
