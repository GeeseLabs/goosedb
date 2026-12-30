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

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;

use goose_iceberg_spec::Literal as SpecLiteral;
pub(crate) use goose_iceberg_spec::ROW_ID;
pub(crate) use goose_iceberg_spec::UPDATED_ID as LAST_UPDATED_SEQUENCE;
pub use goose_iceberg_spec::manifest::PartitionFieldSummary;
use goose_iceberg_spec::manifest::raw as spec_raw;
use goose_ir::DataType;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;

use crate::IoError;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::legacy_partition_fields;
use crate::iceberg::stored_type::StoredType;

#[derive(Debug, Clone)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32, // 0 = data, 1 = deletes
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: i64,
    /// Per-partition-field lower/upper bounds for manifest pruning (`field-id: 507`).
    pub partitions: Option<Vec<PartitionFieldSummary>>,
    /// Iceberg v3 Row Lineage: starting row ID assigned to rows in this manifest (`field-id:
    /// 520`).
    pub first_row_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct DataFileEntry {
    pub content: i32, // 0 = data, 1 = position deletes / v3 DV, 2 = equality deletes
    pub file_path: String,
    pub file_format: String, // "PARQUET", "GOOSE", or "PUFFIN" (for v3 deletion vectors)
    pub partition: HashMap<String, Option<ScalarValue>>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: HashMap<i32, i64>,
    pub value_counts: HashMap<i32, i64>,
    pub null_value_counts: HashMap<i32, i64>,
    pub nan_value_counts: HashMap<i32, i64>,
    pub lower_bounds: HashMap<i32, Vec<u8>>,
    pub upper_bounds: HashMap<i32, Vec<u8>>,
    pub split_offsets: Vec<i64>,
    /// Iceberg v2/v3 equality delete field IDs (`field-id: 135`).
    pub equality_ids: Vec<i32>,
    /// Iceberg v2/v3 referenced data file for scoped deletes / v3 DVs (`field-id: 143`).
    pub referenced_data_file: Option<String>,
    /// Iceberg v3 Deletion Vector byte offset inside Puffin file (`field-id: 144`).
    pub content_offset: Option<i64>,
    /// Iceberg v3 Deletion Vector byte size inside Puffin file (`field-id: 145`).
    pub content_size_in_bytes: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ManifestEntry {
    pub status: i32, // 0 = existing, 1 = added, 2 = deleted
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    /// Iceberg v3 Row Lineage: starting row ID for this data file (`data_file.first_row_id` =
    /// 142).
    pub first_row_id: Option<i64>,
    pub data_file: DataFileEntry,
}

pub fn encode_iceberg_bound(val: &ScalarValue) -> Option<Vec<u8>> {
    let lit = match val {
        ScalarValue::Decimal128(v, _, _) => SpecLiteral::Decimal(*v),
        ScalarValue::Boolean(b) => SpecLiteral::Boolean(*b),
        ScalarValue::Int32(v) => SpecLiteral::Int(*v),
        ScalarValue::Date32(v) => SpecLiteral::Date(*v),
        ScalarValue::Int64(v) => SpecLiteral::Long(*v),
        ScalarValue::TimestampMicros(v) => SpecLiteral::Timestamp(*v),
        ScalarValue::Float32(v) => SpecLiteral::Float(*v),
        ScalarValue::Float64(v) => SpecLiteral::Double(*v),
        ScalarValue::Utf8(s) => SpecLiteral::String(s.clone()),
        ScalarValue::Binary(b) => SpecLiteral::Binary(b.clone()),
        // Narrow integers widen to Iceberg `int` (4-byte little-endian) and unsigned 32/64-bit
        // values to `long` when the value fits, as their stored Iceberg types require.
        ScalarValue::Int8(v) => SpecLiteral::Int(i32::from(*v)),
        ScalarValue::Int16(v) => SpecLiteral::Int(i32::from(*v)),
        ScalarValue::UInt8(v) => SpecLiteral::Int(i32::from(*v)),
        ScalarValue::UInt16(v) => SpecLiteral::Int(i32::from(*v)),
        ScalarValue::UInt32(v) => SpecLiteral::Long(i64::from(*v)),
        ScalarValue::UInt64(v) => SpecLiteral::Long(i64::try_from(*v).ok()?),
        _ => return None,
    };
    goose_iceberg_spec::encode_bound(&lit)
}

pub fn decode_iceberg_bound(bytes: &[u8], dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Decimal(p, s) => {
            let SpecLiteral::Decimal(v) =
                goose_iceberg_spec::decode_bound(bytes, &format!("decimal({p}, {s})"))?
            else {
                return None;
            };
            goose_ir::decimal::checked(v, *p, *s).ok()
        }
        DataType::Boolean => match goose_iceberg_spec::decode_bound(bytes, "boolean")? {
            SpecLiteral::Boolean(b) => Some(ScalarValue::Boolean(b)),
            _ => None,
        },
        DataType::Binary => Some(ScalarValue::Binary(bytes.to_vec())),
        DataType::Int32 => match goose_iceberg_spec::decode_bound(bytes, "int")? {
            SpecLiteral::Int(v) => Some(ScalarValue::Int32(v)),
            _ => None,
        },
        DataType::Date32 => match goose_iceberg_spec::decode_bound(bytes, "date")? {
            SpecLiteral::Date(v) => Some(ScalarValue::Date32(v)),
            _ => None,
        },
        DataType::Int64 => {
            if bytes.len() == 4 {
                match goose_iceberg_spec::decode_bound(bytes, "int")? {
                    SpecLiteral::Int(v) => Some(ScalarValue::Int64(i64::from(v))),
                    _ => None,
                }
            } else {
                match goose_iceberg_spec::decode_bound(bytes, "long")? {
                    SpecLiteral::Long(v) => Some(ScalarValue::Int64(v)),
                    _ => None,
                }
            }
        }
        DataType::TimestampMicros => match goose_iceberg_spec::decode_bound(bytes, "timestamp")? {
            SpecLiteral::Timestamp(v) => Some(ScalarValue::TimestampMicros(v)),
            _ => None,
        },
        DataType::Float32 => match goose_iceberg_spec::decode_bound(bytes, "float")? {
            SpecLiteral::Float(v) => Some(ScalarValue::Float32(v)),
            _ => None,
        },
        DataType::Float64 => {
            if bytes.len() == 4 {
                match goose_iceberg_spec::decode_bound(bytes, "float")? {
                    SpecLiteral::Float(v) => Some(ScalarValue::Float64(f64::from(v))),
                    _ => None,
                }
            } else {
                match goose_iceberg_spec::decode_bound(bytes, "double")? {
                    SpecLiteral::Double(v) => Some(ScalarValue::Float64(v)),
                    _ => None,
                }
            }
        }
        DataType::Utf8 => match goose_iceberg_spec::decode_bound(bytes, "string")? {
            SpecLiteral::String(s) => Some(ScalarValue::Utf8(s)),
            _ => None,
        },
        _ => None,
    }
}

/// A manifest carries the schema that was current when it was written. Rewrites
/// must encode and compare all tuples in the result type of the destination spec.
pub(crate) fn normalize_partition_value<'a>(
    value: &'a ScalarValue,
    target: &DataType,
) -> exn::Result<Cow<'a, ScalarValue>, IoError> {
    if value.data_type() == *target {
        return Ok(Cow::Borrowed(value));
    }
    Ok(Cow::Owned(match (value, target) {
        (ScalarValue::Int32(n), DataType::Int64) => ScalarValue::Int64(i64::from(*n)),
        (ScalarValue::Float32(n), DataType::Float64) => ScalarValue::Float64(f64::from(*n)),
        (ScalarValue::Decimal128(n, p, s), DataType::Decimal(precision, scale))
            if s == scale && p <= precision =>
        {
            goose_ir::decimal::checked(*n, *precision, *scale).map_err(IoError::from)?
        }
        (ScalarValue::Int32(days), DataType::Date32) => ScalarValue::Date32(*days),
        (ScalarValue::Date32(days), DataType::Int32) => ScalarValue::Int32(*days),
        _ => exn::bail!(IoError::data_corruption(format!(
            "Cannot promote Iceberg partition value from {} to {target}",
            value.data_type()
        ))),
    }))
}

fn decimal_fixed_size(precision: u8) -> usize {
    goose_ir::decimal::minimal_be_bytes(10i128.pow(u32::from(precision)) - 1).len()
}

fn partition_field_avro_type(pf: &PartitionField, ice_schema: &IcebergSchema) -> serde_json::Value {
    let tr = pf.transform.to_ascii_lowercase();
    if tr == "day" {
        return serde_json::json!({"type": "int", "logicalType": "date"});
    }
    if matches!(tr.as_str(), "year" | "month" | "hour") || tr.starts_with("bucket[") {
        return serde_json::json!("int");
    }
    if let Some(f) = pf.source(&ice_schema.fields)
        && let Some(pt) = f.primitive_type()
    {
        if let Ok(DataType::Decimal(p, s)) =
            crate::iceberg::metadata::iceberg_type_to_ir(&f.field_type)
        {
            let bytes = decimal_fixed_size(p);
            return serde_json::json!({
                "type": "fixed",
                "name": format!("decimal_{}", pf.field_id),
                "size": bytes,
                "logicalType": "decimal",
                "precision": p,
                "scale": s,
            });
        }
        match f.stored_type() {
            Some(StoredType::Uuid) => {
                return serde_json::json!({
                    "type": "fixed",
                    "name": format!("uuid_{}", pf.field_id),
                    "size": 16,
                    "logicalType": "uuid",
                });
            }
            Some(StoredType::Fixed(width)) => {
                return serde_json::json!({
                    "type": "fixed",
                    "name": format!("fixed_{}", pf.field_id),
                    "size": width,
                });
            }
            Some(StoredType::TimestampNanos { utc }) => {
                return serde_json::json!({
                    "type": "long",
                    "logicalType": "timestamp-nanos",
                    "adjust-to-utc": utc,
                });
            }
            None => {}
        }
        return match pt.to_ascii_lowercase().as_str() {
            "boolean" => serde_json::json!("boolean"),
            "int" => serde_json::json!("int"),
            "date" => serde_json::json!({"type": "int", "logicalType": "date"}),
            "long" => serde_json::json!("long"),
            "time" => serde_json::json!({"type": "long", "logicalType": "time-micros"}),
            "timestamp" => {
                serde_json::json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false})
            }
            "timestamptz" => {
                serde_json::json!({"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true})
            }
            "float" => serde_json::json!("float"),
            "double" => serde_json::json!("double"),
            "binary" => serde_json::json!("bytes"),
            _ => serde_json::json!("string"),
        };
    }
    serde_json::json!("string")
}

pub fn write_manifest_list_with_meta(
    path: &Path,
    entries: &[ManifestListEntry],
    format_version: u8,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
) -> exn::Result<(), IoError> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", p.display()))
        })?;
    }
    let bytes = write_manifest_list_to_bytes(
        entries,
        format_version,
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
    )?;
    crate::local_io::AdmittedFile::write_file(path, bytes)
        .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)))
}

pub fn write_manifest_list_to_bytes(
    entries: &[ManifestListEntry],
    format_version: u8,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
) -> exn::Result<Vec<u8>, IoError> {
    let raw_entries: Vec<spec_raw::RawManifestListEntry> = entries
        .iter()
        .map(|e| spec_raw::RawManifestListEntry {
            manifest_path: e.manifest_path.clone(),
            manifest_length: e.manifest_length,
            partition_spec_id: e.partition_spec_id,
            content: e.content,
            sequence_number: e.sequence_number,
            min_sequence_number: e.min_sequence_number,
            added_snapshot_id: e.added_snapshot_id,
            added_files_count: Some(e.added_files_count),
            existing_files_count: Some(e.existing_files_count),
            deleted_files_count: Some(e.deleted_files_count),
            added_rows_count: e.added_rows_count,
            existing_rows_count: e.existing_rows_count,
            deleted_rows_count: Some(e.deleted_rows_count),
            partitions: e.partitions.clone(),
            first_row_id: e.first_row_id,
        })
        .collect();
    spec_raw::encode_manifest_list(
        &raw_entries,
        format_version,
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
    )
    .map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Avro manifest list write error: {e}"
        )))
    })
}

pub fn read_manifest_list(path: &Path) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let mut file = crate::caching::hot_reader(path).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to open manifest list {}: {e}",
            path.display()
        ))
    })?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to read manifest list {}: {e}",
            path.display()
        ))
    })?;
    parse_manifest_list_bytes(&bytes, &path.to_string_lossy())
}

pub fn read_manifest_list_from_store(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let bytes = crate::caching::hot_bytes_from_store(store, key)?;
    parse_manifest_list_bytes(&bytes, key)
}

pub(crate) fn read_manifest_list_at(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    match store {
        Some(st) => read_manifest_list_from_store(st, key),
        None => read_manifest_list(Path::new(key)),
    }
}

pub(crate) fn parse_manifest_list_bytes(
    bytes: &[u8],
    label: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let raw = spec_raw::decode_manifest_list(bytes).map_err(|e| {
        IoError::data_corruption(format!("Failed to parse manifest list {label}: {e}"))
    })?;
    Ok(raw
        .into_iter()
        .map(|e| ManifestListEntry {
            manifest_path: e.manifest_path,
            manifest_length: e.manifest_length,
            partition_spec_id: e.partition_spec_id,
            content: e.content,
            sequence_number: e.sequence_number,
            min_sequence_number: e.min_sequence_number,
            added_snapshot_id: e.added_snapshot_id,
            // Optional in a v1 manifest list; -1 means "not stated", distinct from 0.
            // Preserve negative row counts as Some(n) so downstream checks distinguish invalid
            // negative counters from absent optional v1 fields.
            added_files_count: e.added_files_count.unwrap_or(-1),
            existing_files_count: e.existing_files_count.unwrap_or(-1),
            deleted_files_count: e.deleted_files_count.unwrap_or(-1),
            added_rows_count: e.added_rows_count,
            existing_rows_count: e.existing_rows_count,
            deleted_rows_count: e.deleted_rows_count.unwrap_or(-1),
            partitions: e.partitions,
            first_row_id: e.first_row_id,
        })
        .collect())
}

pub fn write_manifest_file(
    path: &Path,
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
) -> exn::Result<(), IoError> {
    write_manifest_file_with_version(path, ice_schema, part_spec, entries, 2)
}

pub fn write_manifest_file_with_version(
    path: &Path,
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<(), IoError> {
    write_manifest_file_with_partition_schema(
        path,
        ice_schema,
        ice_schema,
        part_spec,
        entries,
        format_version,
    )
}

pub(crate) fn write_manifest_file_with_partition_schema(
    path: &Path,
    ice_schema: &IcebergSchema,
    partition_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<(), IoError> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", p.display()))
        })?;
    }
    let bytes = write_manifest_file_to_bytes_with_partition_schema(
        ice_schema,
        partition_schema,
        part_spec,
        entries,
        format_version,
    )?;
    crate::local_io::AdmittedFile::write_file(path, bytes)
        .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)))
}

pub fn write_manifest_file_to_bytes(
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<Vec<u8>, IoError> {
    write_manifest_file_to_bytes_with_partition_schema(
        ice_schema,
        ice_schema,
        part_spec,
        entries,
        format_version,
    )
}

pub(crate) fn write_manifest_file_to_bytes_with_partition_schema(
    ice_schema: &IcebergSchema,
    partition_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<Vec<u8>, IoError> {
    let fields = part_spec
        .map(|spec| spec.fields.as_slice())
        .unwrap_or_default();
    let names = goose_iceberg_spec::manifest::avro_partition_names(
        fields.iter().map(|pf| (pf.field_id, pf.name.as_str())),
    );
    let result_types: Vec<_> = fields
        .iter()
        .map(|field| {
            let (source, transform, ty) = field.resolve(&partition_schema.fields)?;
            Some((ty, identity_stored_type(source, transform)))
        })
        .collect();
    let part_specs: Vec<spec_raw::RawPartitionFieldSpec> = fields
        .iter()
        .zip(&names)
        .map(|(pf, name)| spec_raw::RawPartitionFieldSpec {
            avro_name: name.clone(),
            field_id: pf.field_id,
            avro_type: partition_field_avro_type(pf, partition_schema),
        })
        .collect();

    let content = if entries
        .first()
        .is_some_and(|entry| entry.data_file.content != 0)
    {
        "deletes"
    } else {
        "data"
    };
    let user_metadata = [
        (
            "schema",
            serde_json::to_string(ice_schema)
                .map_err(|e| IoError::data_corruption(e.to_string()))?,
        ),
        ("schema-id", ice_schema.schema_id.to_string()),
        (
            "partition-spec",
            serde_json::to_string(fields).map_err(|e| IoError::data_corruption(e.to_string()))?,
        ),
        (
            "partition-spec-id",
            part_spec.map_or(0, |spec| spec.spec_id).to_string(),
        ),
        ("format-version", format_version.to_string()),
        ("content", content.to_owned()),
    ];

    let mut raw_entries = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.data_file.partition.len() != fields.len() {
            for pf in fields {
                if !entry.data_file.partition.contains_key(&pf.name) {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Missing Iceberg partition value for field '{}'",
                        pf.name
                    )));
                }
            }
            exn::bail!(IoError::invalid_sql(format!(
                "Unexpected Iceberg partition values: expected {} fields, got {}",
                fields.len(),
                entry.data_file.partition.len()
            )));
        }
        let mut partition = Vec::with_capacity(fields.len());
        for ((pf, name), ty) in fields.iter().zip(&names).zip(&result_types) {
            let Some(raw) = entry.data_file.partition.get(&pf.name) else {
                exn::bail!(IoError::invalid_sql(format!(
                    "Missing Iceberg partition value for field '{}'",
                    pf.name
                )));
            };
            let sv = raw.as_ref().filter(|v| !v.is_null());
            let value = match (sv, ty) {
                (Some(value), Some((target, stored))) => {
                    let value = normalize_partition_value(value, target)?;
                    match stored {
                        Some(stored) => {
                            encode_stored_partition_value(*stored, &value).ok_or_else(|| {
                                IoError::invalid_sql(format!(
                                    "Invalid Iceberg partition value for field '{}' of type {}",
                                    pf.name,
                                    stored.name()
                                ))
                            })?
                        }
                        None => scalar_to_raw_partition(&value),
                    }
                }
                (Some(_), None) => exn::bail!(IoError::invalid_sql(format!(
                    "Cannot write unsupported Iceberg partition field '{}'",
                    pf.name
                ))),
                (None, _) => spec_raw::RawPartitionValue::Null,
            };
            partition.push((name.clone(), value));
        }

        let df = &entry.data_file;
        raw_entries.push(spec_raw::RawManifestEntry {
            status: entry.status,
            snapshot_id: entry.snapshot_id,
            sequence_number: entry.sequence_number,
            file_sequence_number: entry.file_sequence_number,
            first_row_id: entry.first_row_id,
            data_file: spec_raw::RawDataFile {
                content: df.content,
                file_path: df.file_path.clone(),
                file_format: df.file_format.clone(),
                partition,
                record_count: df.record_count,
                file_size_in_bytes: df.file_size_in_bytes,
                column_sizes: df.column_sizes.iter().map(|(&k, &v)| (k, v)).collect(),
                value_counts: df.value_counts.iter().map(|(&k, &v)| (k, v)).collect(),
                null_value_counts: df.null_value_counts.iter().map(|(&k, &v)| (k, v)).collect(),
                nan_value_counts: df.nan_value_counts.iter().map(|(&k, &v)| (k, v)).collect(),
                lower_bounds: df
                    .lower_bounds
                    .iter()
                    .map(|(&k, v)| (k, v.clone()))
                    .collect(),
                upper_bounds: df
                    .upper_bounds
                    .iter()
                    .map(|(&k, v)| (k, v.clone()))
                    .collect(),
                split_offsets: df.split_offsets.clone(),
                equality_ids: df.equality_ids.clone(),
                sort_order_id: None,
                referenced_data_file: df.referenced_data_file.clone(),
                content_offset: df.content_offset,
                content_size_in_bytes: df.content_size_in_bytes,
            },
        });
    }

    spec_raw::encode_manifest(&raw_entries, &part_specs, format_version, &user_metadata).map_err(
        |e| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Avro manifest write error: {e}"
            )))
        },
    )
}

/// The stored type of partition values that keep the type of their source.
pub(crate) fn identity_stored_type(
    source: &IcebergField,
    transform: PartitionTransform,
) -> Option<StoredType> {
    source
        .stored_type()
        .filter(|_| transform == PartitionTransform::Identity)
}

/// Encodes a stored-type partition value using its matching Avro physical wire type.
/// `timestamp_ns` / `timestamptz_ns` use Avro `long` (`timestamp-nanos`), while `uuid` and
/// `fixed[L]` use Avro `fixed`.
pub(crate) fn encode_stored_partition_value(
    stored: StoredType,
    value: &ScalarValue,
) -> Option<spec_raw::RawPartitionValue> {
    let bytes = stored.encode(value)?;
    match stored {
        StoredType::TimestampNanos { .. } => {
            let raw: [u8; 8] = bytes.try_into().ok()?;
            Some(spec_raw::RawPartitionValue::Long(i64::from_le_bytes(raw)))
        }
        StoredType::Uuid | StoredType::Fixed(_) => Some(spec_raw::RawPartitionValue::Fixed(bytes)),
    }
}

fn scalar_to_raw_partition(sv: &ScalarValue) -> spec_raw::RawPartitionValue {
    match sv {
        ScalarValue::Decimal128(v, precision, _) => {
            let bytes = v.to_be_bytes();
            let size = decimal_fixed_size(*precision);
            // Iceberg partition decimals use Avro `fixed` logicalType=decimal (no length prefix).
            spec_raw::RawPartitionValue::Fixed(bytes[bytes.len() - size..].to_vec())
        }
        ScalarValue::Boolean(b) => spec_raw::RawPartitionValue::Boolean(*b),
        ScalarValue::Int32(i) => spec_raw::RawPartitionValue::Int(*i),
        ScalarValue::Date32(i) => spec_raw::RawPartitionValue::Date(*i),
        ScalarValue::Int64(l) => spec_raw::RawPartitionValue::Long(*l),
        ScalarValue::TimestampMicros(l) => spec_raw::RawPartitionValue::TimestampMicros(*l),
        ScalarValue::Float32(f) => spec_raw::RawPartitionValue::Float(*f),
        ScalarValue::Float64(d) => spec_raw::RawPartitionValue::Double(*d),
        ScalarValue::Utf8(s) => spec_raw::RawPartitionValue::String(s.clone()),
        ScalarValue::Binary(b) => spec_raw::RawPartitionValue::Bytes(b.clone()),
        ScalarValue::Variant(v) => {
            spec_raw::RawPartitionValue::String(v.to_json_with_numeric_timestamps())
        }
        _ => spec_raw::RawPartitionValue::Null,
    }
}

/// Resolve inherited IDs in manifest order before skipping deleted or unselected files.
/// Resolves a manifest entry's effective data sequence number per the Iceberg v2/v3 spec:
/// only `ADDED` (`status == 1`) entries inherit `manifest.sequence_number`; `EXISTING`
/// (`status == 0`) entries with a missing sequence number belong to v1/pre-sequence snapshots
/// and resolve to `0`, never inheriting a rewritten manifest's higher sequence number.
pub(crate) fn effective_entry_sequence_number(
    entry: &ManifestEntry,
    manifest: &ManifestListEntry,
) -> i64 {
    if entry.status == 1 {
        entry.sequence_number.unwrap_or(manifest.sequence_number)
    } else {
        entry.sequence_number.unwrap_or(0)
    }
}

pub(crate) fn resolve_file_row_ids(
    entries: &mut [ManifestEntry],
    content: i32,
    mut cursor: Option<i64>,
) -> exn::Result<(), IoError> {
    if cursor.is_some_and(|id| id < 0) {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Negative manifest first row ID",
        )));
    }
    for entry in entries {
        if entry.first_row_id.is_some_and(|id| id < 0) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Negative file first row ID",
            )));
        }
        if entry.data_file.record_count < 0 || !matches!(entry.status, 0..=2) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid manifest entry status or row count",
            )));
        }
        if content == 0 && entry.data_file.content == 0 && entry.status != 2 {
            if entry.first_row_id.is_none()
                && let Some(start) = cursor
            {
                entry.first_row_id = Some(start);
                cursor = Some(
                    start
                        .checked_add(entry.data_file.record_count)
                        .ok_or_else(|| IoError::data_corruption("Iceberg row ID overflow"))?,
                );
            }
        } else {
            entry.first_row_id = None;
        }
    }
    Ok(())
}

pub fn read_manifest_file(path: &Path) -> exn::Result<Vec<ManifestEntry>, IoError> {
    read_manifest_file_with_schemas(path, &[])
}

pub(crate) fn read_manifest_file_with_schemas(
    path: &Path,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let mut file = crate::caching::hot_reader(path).map_err(|e| {
        IoError::data_corruption(format!("Failed to open manifest {}: {e}", path.display()))
    })?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).map_err(|e| {
        IoError::data_corruption(format!("Failed to read manifest {}: {e}", path.display()))
    })?;
    parse_manifest_file_bytes_with_schemas(&bytes, &path.to_string_lossy(), historical_schemas)
}

pub fn read_manifest_file_from_store(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    read_manifest_file_from_store_with_schemas(store, key, &[])
}

pub(crate) fn read_manifest_file_from_store_with_schemas(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let bytes = crate::caching::hot_bytes_from_store(store, key)?;
    parse_manifest_file_bytes_with_schemas(&bytes, key, historical_schemas)
}

pub(crate) fn read_manifest_file_at_with_schemas(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    match store {
        Some(st) => read_manifest_file_from_store_with_schemas(st, key, historical_schemas),
        None => read_manifest_file_with_schemas(Path::new(key), historical_schemas),
    }
}

/// Fetch and decode concurrently, returning results in input order.
pub(crate) fn read_remote_manifests<T: Send>(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    keys: Vec<String>,
    decode: impl Fn(&[u8], &str) -> exn::Result<T, IoError> + Sync,
) -> exn::Result<Vec<T>, IoError> {
    crate::object_store::meta_pipeline::run_interleaved_fetch_decode(
        store.clone(),
        keys,
        crate::ObjectStoreScanOptions::default().io_concurrency,
        |store, key| Box::pin(fetch_snapshot_manifest_bytes_async(store, key, None)),
        |key, bytes| decode(&bytes, key),
    )
}

/// Reduce each decoded manifest on its worker so count backfills only retain totals.
pub(crate) fn map_manifest_files<T: Send + Sync>(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    keys: Vec<String>,
    map: impl Fn(Vec<ManifestEntry>) -> exn::Result<T, IoError> + Sync,
) -> exn::Result<Vec<T>, IoError> {
    map_manifest_files_with_schemas(store, keys, &[], map)
}

pub(crate) fn map_manifest_files_with_schemas<T: Send + Sync>(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    keys: Vec<String>,
    historical_schemas: &[IcebergSchema],
    map: impl Fn(Vec<ManifestEntry>) -> exn::Result<T, IoError> + Sync,
) -> exn::Result<Vec<T>, IoError> {
    if keys.len() <= 1 {
        return keys
            .iter()
            .map(|key| {
                map(read_manifest_file_at_with_schemas(
                    store,
                    key,
                    historical_schemas,
                )?)
            })
            .collect();
    }
    if let Some(store) = store {
        return read_remote_manifests(store, keys, |bytes, key| {
            map(parse_manifest_file_bytes_with_schemas(
                bytes,
                key,
                historical_schemas,
            )?)
        });
    }
    crate::parquet_reader::metadata::try_map(
        &keys,
        crate::object_store::meta_pipeline::metadata_decode_threads(keys.len()),
        || (),
        |key, ()| {
            map(read_manifest_file_with_schemas(
                Path::new(key),
                historical_schemas,
            )?)
        },
    )
}

pub(crate) async fn fetch_snapshot_manifest_bytes_async(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
    expected_bytes: Option<usize>,
) -> exn::Result<bytes::Bytes, IoError> {
    match expected_bytes {
        Some(size) => {
            let bytes =
                crate::object_store::admitted_range_async(store.as_ref(), key, 0, size).await?;
            if bytes.len() != size {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest {key} is {} bytes, but the manifest list records {size}",
                    bytes.len()
                )));
            }
            Ok(bytes)
        }
        None => crate::object_store::admitted_hot_bytes_async(store.as_ref(), key).await,
    }
}

pub(crate) fn parse_snapshot_manifest_bytes_with_schemas(
    bytes: &[u8],
    key: &str,
    manifest: &ManifestListEntry,
    check_entry_count: bool,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let mut entries = parse_manifest_file_bytes_with_schemas(bytes, key, historical_schemas)?;
    if check_entry_count {
        check_manifest_entry_count(key, manifest, &entries)?;
    }
    resolve_file_row_ids(&mut entries, manifest.content, manifest.first_row_id)?;
    Ok(entries)
}

#[cfg(feature = "test-utils")]
pub(crate) fn read_snapshot_manifest_at(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
    manifest: &ManifestListEntry,
    expected_bytes: Option<usize>,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    read_snapshot_manifest_at_with_schemas(store, key, manifest, expected_bytes, &[])
}

pub(crate) fn read_snapshot_manifest_at_with_schemas(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
    manifest: &ManifestListEntry,
    expected_bytes: Option<usize>,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let mut entries = match (expected_bytes, store) {
        (Some(size), Some(store)) => {
            let bytes = crate::object_store::admitted_range(store, key, 0, size)?;
            if bytes.len() != size {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest {key} is {} bytes, but the manifest list records {size}",
                    bytes.len()
                )));
            }
            parse_manifest_file_bytes_with_schemas(bytes.as_ref(), key, historical_schemas)?
        }
        (Some(size), None) => {
            let invalid = |e| IoError::data_corruption(format!("Iceberg manifest {key}: {e}"));
            let file = crate::local_io::AdmittedFile::open(key).map_err(invalid)?;
            if file.metadata().map_err(invalid)?.len() != size as u64 {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest size mismatch: {key}"
                )));
            }
            let mut bytes = Vec::with_capacity(size);
            file.take(size as u64)
                .read_to_end(&mut bytes)
                .map_err(invalid)?;
            parse_manifest_file_bytes_with_schemas(&bytes, key, historical_schemas)?
        }
        (None, _) => read_manifest_file_at_with_schemas(store, key, historical_schemas)?,
    };
    check_manifest_entry_count(key, manifest, &entries)?;
    resolve_file_row_ids(&mut entries, manifest.content, manifest.first_row_id)?;
    Ok(entries)
}

/// Compares a parsed manifest against the entry counts the manifest list records.
pub(crate) fn check_manifest_entry_count(
    key: &str,
    manifest: &ManifestListEntry,
    entries: &[ManifestEntry],
) -> exn::Result<(), IoError> {
    let (added, existing, deleted) = (
        manifest.added_files_count,
        manifest.existing_files_count,
        manifest.deleted_files_count,
    );
    if added < -1 || existing < -1 || deleted < -1 {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Iceberg manifest {key} has invalid negative file counts ({added}, {existing}, {deleted})"
        ))));
    }
    if added == -1 || existing == -1 || deleted == -1 {
        return Ok(());
    }
    let expected = (added as u64) + (existing as u64) + (deleted as u64);
    if (entries.len() as u64) < expected {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Iceberg manifest {key} has {} entries, but the manifest list records {expected}",
            entries.len()
        ))));
    }
    Ok(())
}

pub(crate) fn parse_manifest_file_bytes(
    bytes: &[u8],
    label: &str,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    parse_manifest_file_bytes_with_schemas(bytes, label, &[])
}

pub(crate) fn parse_manifest_file_bytes_with_schemas(
    bytes: &[u8],
    label: &str,
    historical_schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let label = crate::redact_uri(label);
    let (header, raw_entries) = spec_raw::decode_manifest(bytes)
        .map_err(|e| IoError::data_corruption(format!("Failed to parse manifest {label}: {e}")))?;

    let mut partition_fields = HashMap::new();
    if let Some(spec) = header.metadata.get("partition-spec") {
        // V1 manifest schemas can omit the schema ID.
        #[derive(serde::Deserialize)]
        struct ManifestSchema {
            fields: Vec<IcebergField>,
        }
        let schema: Option<ManifestSchema> = header
            .metadata
            .get("schema")
            .map(|raw| serde_json::from_slice(raw))
            .transpose()
            .map_err(|e| IoError::data_corruption(format!("Invalid manifest {label}: {e}")))?;
        let mut ordered_historical: Vec<&IcebergSchema> = historical_schemas.iter().collect();
        ordered_historical.sort_by_key(|s| std::cmp::Reverse(s.schema_id));
        let fields: Vec<PartitionField> = if header
            .metadata
            .get("format-version")
            .is_none_or(|version| version.as_slice() == b"1")
        {
            serde_json::from_slice(spec).and_then(legacy_partition_fields)
        } else {
            serde_json::from_slice(spec)
        }
        .map_err(|e| IoError::data_corruption(format!("Invalid manifest {label}: {e}")))?;
        for field in fields {
            let transform = field
                .single_source_id()
                .and_then(|_| PartitionTransform::parse(&field.transform));
            let result_type = schema
                .as_ref()
                .and_then(|s| field.resolve(&s.fields))
                .or_else(|| {
                    ordered_historical
                        .iter()
                        .find_map(|s| field.resolve(&s.fields))
                })
                .map(|(_, _, ty)| ty);
            let stored = schema
                .as_ref()
                .and_then(|s| field.source(&s.fields))
                .or_else(|| {
                    ordered_historical
                        .iter()
                        .find_map(|s| field.source(&s.fields))
                })
                .zip(transform)
                .and_then(|(source, transform)| identity_stored_type(source, transform));
            let name = header
                .partition_field_ids
                .get(&field.field_id)
                .unwrap_or(&field.name);
            partition_fields.insert(name.clone(), (field.name, transform, result_type, stored));
        }
    }

    let mut out = Vec::with_capacity(raw_entries.len());
    for entry in raw_entries {
        let df = entry.data_file;
        let mut partition = HashMap::new();
        for (k, v) in df.partition {
            let field = partition_fields.get(&k);
            let name = field.map_or(&k, |(name, ..)| name);
            let stored = field.and_then(|(.., stored)| *stored);
            let value = match v {
                spec_raw::RawPartitionValue::Null => None,
                spec_raw::RawPartitionValue::Int(days)
                    if matches!(field, Some((_, Some(PartitionTransform::Day), ..))) =>
                {
                    Some(ScalarValue::Date32(days))
                }
                spec_raw::RawPartitionValue::Decimal {
                    bytes,
                    precision,
                    scale,
                } => {
                    let decimal_ty = match field {
                        Some((_, _, Some(DataType::Decimal(p, s)), _)) => Some((*p, *s)),
                        _ => header
                            .partition_decimals
                            .get(&k)
                            .copied()
                            .or(Some((precision, scale))),
                    };
                    match (decimal_ty, field) {
                        (Some((p, s)), _) => Some(
                            goose_ir::decimal::checked(
                                goose_ir::decimal::from_be_bytes(&bytes).map_err(IoError::from)?,
                                p,
                                s,
                            )
                            .map_err(IoError::from)?,
                        ),
                        (None, Some((_, None, ..))) => Some(ScalarValue::Binary(bytes)),
                        _ => exn::bail!(IoError::data_corruption("Missing decimal partition type")),
                    }
                }
                spec_raw::RawPartitionValue::Boolean(b) => Some(ScalarValue::Boolean(b)),
                spec_raw::RawPartitionValue::Int(i) => Some(ScalarValue::Int32(i)),
                spec_raw::RawPartitionValue::Date(d) => Some(ScalarValue::Date32(d)),
                spec_raw::RawPartitionValue::Long(l) => match stored {
                    Some(stored) => stored.decode(&l.to_le_bytes()),
                    None => Some(ScalarValue::Int64(l)),
                },
                spec_raw::RawPartitionValue::TimestampMicros(l) => {
                    Some(ScalarValue::TimestampMicros(l))
                }
                spec_raw::RawPartitionValue::TimeMicros(l) => Some(ScalarValue::Int64(l)),
                spec_raw::RawPartitionValue::Float(f) => Some(ScalarValue::Float32(f)),
                spec_raw::RawPartitionValue::Double(d) => Some(ScalarValue::Float64(d)),
                spec_raw::RawPartitionValue::String(s) => Some(ScalarValue::Utf8(s)),
                spec_raw::RawPartitionValue::Bytes(b) | spec_raw::RawPartitionValue::Fixed(b) => {
                    match stored {
                        Some(stored) => Some(stored.decode(&b).ok_or_else(|| {
                            IoError::data_corruption(format!(
                                "Invalid length {} of Iceberg partition value '{name}' of type {}",
                                b.len(),
                                stored.name()
                            ))
                        })?),
                        None => Some(ScalarValue::Binary(b)),
                    }
                }
                spec_raw::RawPartitionValue::Uuid(u) => StoredType::Uuid.decode(&u),
            };
            if partition.insert(name.clone(), value).is_some() {
                exn::bail!(IoError::data_corruption(format!(
                    "Duplicate Iceberg partition field '{name}'"
                )));
            }
        }

        out.push(ManifestEntry {
            status: entry.status,
            snapshot_id: entry.snapshot_id,
            sequence_number: entry.sequence_number,
            file_sequence_number: entry.file_sequence_number,
            first_row_id: entry.first_row_id,
            data_file: DataFileEntry {
                content: df.content,
                file_path: df.file_path,
                file_format: df.file_format,
                partition,
                record_count: df.record_count,
                file_size_in_bytes: df.file_size_in_bytes,
                column_sizes: df.column_sizes.into_iter().collect(),
                value_counts: df.value_counts.into_iter().collect(),
                null_value_counts: df.null_value_counts.into_iter().collect(),
                nan_value_counts: df.nan_value_counts.into_iter().collect(),
                lower_bounds: df.lower_bounds.into_iter().collect(),
                upper_bounds: df.upper_bounds.into_iter().collect(),
                split_offsets: df.split_offsets,
                equality_ids: df.equality_ids,
                referenced_data_file: df.referenced_data_file,
                content_offset: df.content_offset,
                content_size_in_bytes: df.content_size_in_bytes,
            },
        });
    }
    Ok(out)
}
