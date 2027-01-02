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

//! Target-`IcebergSchema`-aware typed nested Parquet schema, encoding, and leaf metadata.
//!
//! Keeps `goose-vector`'s in-engine representation uniformly `Variant` while projecting
//! `Variant` values into native Arrow/Parquet `Struct`, `List`, and `Map` trees with exact
//! `PARQUET:field_id` metadata, declared struct field order, `required` nullability checks,
//! and strong-typed map keys at the Iceberg Parquet write boundary.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::TimeUnit;
use goose_iceberg_spec::IcebergType;
pub(crate) use goose_io::nested_arrow::VARIANT_EXTENSION;
pub(crate) use goose_io::nested_arrow::variant_field;
use goose_ir::DataType;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergFieldExt;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::typed_to_ir;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;

/// One expected primitive leaf column inside a staged Iceberg Parquet file.
#[derive(Debug, Clone)]
pub(crate) struct ExpectedIcebergLeaf {
    pub(crate) id: i32,
    pub(crate) field: IcebergField,
    pub(crate) ir_type: DataType,
    /// `true` when the leaf lies beneath any Iceberg `list` or `map` (`max_rep_level > 0`).
    pub(crate) repeated: bool,
}

pub(crate) fn has_nested_fields(fields: &[IcebergField]) -> bool {
    fields.iter().any(|f| f.ty.as_primitive().is_none())
}

fn with_field_id(mut field: ArrowField, id: i32) -> ArrowField {
    field
        .metadata_mut()
        .insert(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
    field
}

/// Builds a typed Arrow field tree from an [`IcebergField`], attaching `PARQUET:field_id`
/// recursively to every node and preserving exact declared struct field order.
pub(crate) fn iceberg_field_to_arrow_field(
    field: &IcebergField,
) -> exn::Result<ArrowField, IoError> {
    iceberg_type_to_arrow_field(&field.name, field.id, !field.required, &field.ty)
}

fn iceberg_type_to_arrow_field(
    name: &str,
    id: i32,
    nullable: bool,
    ty: &IcebergType,
) -> exn::Result<ArrowField, IoError> {
    if let Some(prim) = ty.as_primitive() {
        let lower = prim.to_ascii_lowercase();
        let mut ext: Option<&'static str> = None;
        let arrow_dt = match lower.as_str() {
            "boolean" => ArrowDataType::Boolean,
            "int" => ArrowDataType::Int32,
            "long" => ArrowDataType::Int64,
            "float" => ArrowDataType::Float32,
            "double" => ArrowDataType::Float64,
            "string" => ArrowDataType::Utf8,
            "binary" => ArrowDataType::Binary,
            "date" => ArrowDataType::Date32,
            "time" => ArrowDataType::Time64(TimeUnit::Microsecond),
            "timestamp" => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamptz" => ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "variant" => return Ok(with_field_id(variant_field(name, nullable), id)),
            d if d.starts_with("decimal(") && d.ends_with(')') => {
                let DataType::Decimal(p, s) = typed_to_ir(ty)? else {
                    unreachable!("decimal parses to DataType::Decimal");
                };
                ArrowDataType::Decimal128(p, s)
            }
            other => match StoredType::parse(other) {
                Some(StoredType::Uuid) => {
                    ext = Some("arrow.uuid");
                    ArrowDataType::FixedSizeBinary(16)
                }
                Some(StoredType::Fixed(width)) => ArrowDataType::FixedSizeBinary(
                    i32::try_from(width)
                        .map_err(|_| IoError::data_corruption("Iceberg fixed width overflow"))?,
                ),
                Some(StoredType::TimestampNanos { utc }) => {
                    ArrowDataType::Timestamp(TimeUnit::Nanosecond, utc.then(|| "UTC".into()))
                }
                None => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Iceberg type '{other}' for field '{name}'"
                ))),
            },
        };
        let mut field = with_field_id(ArrowField::new(name, arrow_dt, nullable), id);
        if let Some(ext_name) = ext {
            field
                .metadata_mut()
                .insert(ARROW_EXTENSION_NAME_KEY.to_owned(), ext_name.to_owned());
        }
        return Ok(field);
    }

    match ty {
        IcebergType::Struct { fields: children } => {
            let mut arrow_children = Vec::with_capacity(children.len());
            for child in children {
                arrow_children.push(Arc::new(iceberg_field_to_arrow_field(child)?));
            }
            Ok(with_field_id(
                ArrowField::new(
                    name,
                    ArrowDataType::Struct(ArrowFields::from(arrow_children)),
                    nullable,
                ),
                id,
            ))
        }
        IcebergType::List {
            element_id: elem_id,
            element_required: elem_required,
            element: elem_ty,
            ..
        } => {
            let elem_field =
                iceberg_type_to_arrow_field("element", *elem_id, !elem_required, elem_ty)?;
            Ok(with_field_id(
                ArrowField::new(name, ArrowDataType::List(Arc::new(elem_field)), nullable),
                id,
            ))
        }
        IcebergType::Map {
            key_id,
            value_id: val_id,
            value_required: val_required,
            key: key_ty,
            value: val_ty,
            ..
        } => {
            // Iceberg map keys are always required (non-nullable).
            let key_field = iceberg_type_to_arrow_field("key", *key_id, false, key_ty)?;
            let val_field = iceberg_type_to_arrow_field("value", *val_id, !val_required, val_ty)?;
            let entries = ArrowField::new(
                "key_value",
                ArrowDataType::Struct(ArrowFields::from(vec![
                    Arc::new(key_field),
                    Arc::new(val_field),
                ])),
                false,
            );
            Ok(with_field_id(
                ArrowField::new(name, ArrowDataType::Map(Arc::new(entries), false), nullable),
                id,
            ))
        }
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Iceberg complex type for field '{name}': {ty}"
        ))),
    }
}

/// Collects every field ID declared anywhere in `schema` (top-level and nested).
pub(crate) fn collect_all_field_ids(schema: &IcebergSchema) -> exn::Result<HashSet<i32>, IoError> {
    let mut ids = HashSet::new();
    for field in &schema.fields {
        field.any_field(|id, _| {
            ids.insert(id);
            false
        });
    }
    Ok(ids)
}

/// Collects every expected primitive Parquet leaf column for `schema` in schema traversal order.
pub(crate) fn collect_expected_leaves(
    schema: &IcebergSchema,
) -> exn::Result<Vec<ExpectedIcebergLeaf>, IoError> {
    let mut leaves = Vec::new();
    for field in &schema.fields {
        collect_leaves_in_field(field, false, &mut leaves)?;
    }
    Ok(leaves)
}

fn collect_leaves_in_field(
    field: &IcebergField,
    repeated: bool,
    out: &mut Vec<ExpectedIcebergLeaf>,
) -> exn::Result<(), IoError> {
    if field.ty.as_primitive().is_some() {
        let ir_type = typed_to_ir(&field.ty)?;
        out.push(ExpectedIcebergLeaf {
            id: field.id,
            field: field.clone(),
            ir_type,
            repeated,
        });
        return Ok(());
    }

    match &field.ty {
        IcebergType::Struct { fields } => {
            for child in fields {
                collect_leaves_in_field(child, repeated, out)?;
            }
            Ok(())
        }
        IcebergType::List {
            element_id,
            element,
            element_required,
            ..
        } => collect_leaves_in_field(
            &IcebergField::new(*element_id, "element", *element.clone(), *element_required),
            true,
            out,
        ),
        IcebergType::Map {
            key_id,
            key,
            value_id,
            value,
            value_required,
            ..
        } => {
            collect_leaves_in_field(
                &IcebergField::new(*key_id, "key", *key.clone(), true),
                true,
                out,
            )?;
            collect_leaves_in_field(
                &IcebergField::new(*value_id, "value", *value.clone(), *value_required),
                true,
                out,
            )
        }
        IcebergType::Primitive(_) => unreachable!(),
    }
}

/// Applies Iceberg logical types (nested Struct/List/Map, `parquet.variant`, UUID, fixed-width,
/// nanosecond timestamps, time, and UTC timestamptz) to an [`AdaptiveParquetWriter`] or
/// [`crate::parquet_writer::StreamingParquetWriter`] before its first batch is written.
pub(crate) fn apply_iceberg_types_to_arrow_schema(
    plan: &crate::adaptive_encoder::ParquetEncodePlan,
    schema: &mut arrow_schema::Schema,
    columns: &[IcebergField],
) -> exn::Result<(), IoError> {
    use parquet::basic::Encoding;
    use parquet::basic::LogicalType;

    fn field_extension(field: &ArrowField) -> Option<LogicalType> {
        match field
            .metadata()
            .get(ARROW_EXTENSION_NAME_KEY)
            .map(String::as_str)
        {
            Some("arrow.json") => Some(LogicalType::Json),
            Some(VARIANT_EXTENSION) => Some(LogicalType::Variant(parquet::basic::VariantType {
                specification_version: Some(1),
            })),
            _ => None,
        }
    }

    if columns.len() != schema.fields.len() {
        exn::bail!(IoError::internal(
            "Iceberg and Parquet schema widths differ"
        ));
    }
    if !columns.iter().zip(&schema.fields).any(|(c, field)| {
        c.ty.as_primitive().is_none()
            || c.stored_type().is_some()
            || matches!(
                c.ty.as_primitive(),
                Some("time" | "timestamptz" | "variant")
            )
            || matches!(field_extension(field), Some(LogicalType::Variant(_)))
    }) {
        return Ok(());
    }
    for column in columns {
        if matches!(
            column.stored_type(),
            Some(StoredType::Uuid | StoredType::Fixed(_))
        ) && let Some(decision) = plan.columns.iter().find(|c| c.column == column.name)
            && decision.fallback_encoding == Encoding::DELTA_LENGTH_BYTE_ARRAY.to_string()
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Parquet encoding '{}' is unsupported for Iceberg column '{}' ({})",
                decision.fallback_encoding, column.name, column.ty
            )));
        }
    }
    let mut fields = schema.fields.to_vec();
    for (field, column) in fields.iter_mut().zip(columns) {
        if matches!(column.ty.as_primitive(), None | Some("variant")) {
            if !matches!(
                field_extension(field),
                Some(LogicalType::Json | LogicalType::Variant(_))
            ) {
                exn::bail!(IoError::internal("Incompatible nested Iceberg column type"));
            }
            *field = Arc::new(iceberg_field_to_arrow_field(column)?);
            continue;
        }
        let ty = match (column.ty.as_primitive(), field.data_type()) {
            (Some(name), ty) if let Some(stored) = StoredType::parse(name) => match (stored, ty) {
                (StoredType::Uuid, ArrowDataType::Utf8) => {
                    Arc::make_mut(field)
                        .metadata_mut()
                        .insert("ARROW:extension:name", "arrow.uuid");
                    ArrowDataType::FixedSizeBinary(16)
                }
                (StoredType::Fixed(width), ArrowDataType::Binary) => {
                    ArrowDataType::FixedSizeBinary(width as i32)
                }
                (
                    StoredType::TimestampNanos { utc },
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, _),
                ) => ArrowDataType::Timestamp(TimeUnit::Nanosecond, utc.then(|| "UTC".into())),
                _ => exn::bail!(IoError::internal("Incompatible Iceberg column type")),
            },
            (Some("string"), ArrowDataType::Struct(_))
                if matches!(field_extension(field), Some(LogicalType::Variant(_))) =>
            {
                Arc::make_mut(field)
                    .metadata_mut()
                    .insert("ARROW:extension:name", "arrow.json");
                ArrowDataType::Utf8
            }
            (Some("time"), ArrowDataType::Int64) => ArrowDataType::Time64(TimeUnit::Microsecond),
            (Some("timestamptz"), ArrowDataType::Timestamp(TimeUnit::Microsecond, _)) => {
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            (Some("time" | "timestamptz"), _) => {
                exn::bail!(IoError::internal("Incompatible Iceberg temporal column"))
            }
            _ => continue,
        };
        *field = Arc::new(field.as_ref().clone().with_data_type(ty));
    }
    schema.fields = fields.into();
    Ok(())
}

/// Extension trait for configuring Iceberg logical types on [`crate::AdaptiveParquetWriter`] and
/// [`crate::StreamingParquetWriter`].
#[cfg(feature = "test-utils")]
pub trait ParquetWriterIcebergExt {
    fn set_iceberg_types(&mut self, columns: &[IcebergField]) -> exn::Result<(), IoError>;
}

#[cfg(feature = "test-utils")]
impl ParquetWriterIcebergExt for crate::AdaptiveParquetWriter {
    fn set_iceberg_types(&mut self, columns: &[IcebergField]) -> exn::Result<(), IoError> {
        self.transform_arrow_schema(|plan, schema| {
            apply_iceberg_types_to_arrow_schema(plan, schema, columns)
        })
    }
}

#[cfg(feature = "test-utils")]
impl ParquetWriterIcebergExt for crate::StreamingParquetWriter {
    fn set_iceberg_types(&mut self, columns: &[IcebergField]) -> exn::Result<(), IoError> {
        self.transform_arrow_schema(|plan, schema| {
            apply_iceberg_types_to_arrow_schema(plan, schema, columns)
        })
    }
}
