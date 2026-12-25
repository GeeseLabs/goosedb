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
use std::collections::HashMap;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::plan::IcebergTemporalType;
use serde::Deserialize;
use serde::Serialize;

use super::stored_type::StoredType;
use super::stored_type::nanos_to_micros;
use super::stored_type::parse_uuid;
pub use crate::child_uri;
use crate::error::IoError;
use crate::opendal_store::percent_encode_uri_path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergField {
    pub id: i32,
    pub name: String,
    pub required: bool,
    #[serde(rename = "type")]
    pub field_type: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_default: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write_default: Option<serde_json::Value>,
}

pub(super) fn temporal_columns(fields: &[IcebergField]) -> BTreeMap<String, IcebergTemporalType> {
    fields
        .iter()
        .filter_map(|field| field.temporal_type().map(|ty| (field.name.clone(), ty)))
        .collect()
}

/// Nested fields read as Variant, whose primitive encoding cannot retain their field IDs.
pub(super) fn reject_nested_fields(fields: &[IcebergField]) -> exn::Result<(), IoError> {
    if let Some(field) = fields.iter().find(|f| f.primitive_type().is_none()) {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot write nested Iceberg column '{}' as Variant",
            field.name
        )));
    }
    Ok(())
}

/// Values execute in microseconds, so rewriting data files would drop stored nanoseconds.
pub(super) fn reject_nanosecond_fields(fields: &[IcebergField]) -> exn::Result<(), IoError> {
    if let Some(field) = fields
        .iter()
        .find(|f| matches!(f.stored_type(), Some(StoredType::TimestampNanos { .. })))
    {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot rewrite data files of a table with nanosecond timestamp column '{}': \
             values are read in microseconds",
            field.name
        )));
    }
    Ok(())
}

impl IcebergField {
    pub fn primitive_type(&self) -> Option<&str> {
        self.field_type.as_str()
    }

    pub(super) fn temporal_type(&self) -> Option<IcebergTemporalType> {
        IcebergTemporalType::parse(self.primitive_type()?)
    }

    /// Decode an initial or write default before losing the distinction between time and long.
    pub fn parse_default(&self, value: &serde_json::Value) -> exn::Result<ScalarValue, IoError> {
        if self.primitive_type() == Some("time") && !value.is_null() {
            let invalid =
                || IoError::data_corruption(format!("Invalid Iceberg time default {value}"));
            let micros = if let Some(text) = value.as_str() {
                let (hms, frac) = match text.split_once('.') {
                    Some((hms, frac)) if !frac.is_empty() && frac.len() <= 6 => (hms, frac),
                    Some(_) => return Err(invalid().into()),
                    None => (text, ""),
                };
                let mut parts = hms.split(':');
                let (Some(h), Some(m), Some(s), None) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return Err(invalid().into());
                };
                if h.len() != 2
                    || m.len() != 2
                    || s.len() != 2
                    || !frac.bytes().all(|b| b.is_ascii_digit())
                {
                    return Err(invalid().into());
                }
                let h: i8 = h.parse().map_err(|_| invalid())?;
                let m: i8 = m.parse().map_err(|_| invalid())?;
                let s: i8 = s.parse().map_err(|_| invalid())?;
                let mut scale = 100_000i32;
                let mut subsec_micros = 0i32;
                for b in frac.bytes() {
                    subsec_micros += i32::from(b - b'0') * scale;
                    scale /= 10;
                }
                let time = jiff::civil::Time::new(h, m, s, subsec_micros * 1_000)
                    .map_err(|_| invalid())?;
                let secs = i64::from(time.hour()) * 3_600
                    + i64::from(time.minute()) * 60
                    + i64::from(time.second());
                secs * 1_000_000 + i64::from(time.subsec_nanosecond() / 1_000)
            } else {
                value
                    .as_i64()
                    .filter(|v| (0..super::partition::MICROS_PER_DAY).contains(v))
                    .ok_or_else(invalid)?
            };
            return Ok(ScalarValue::Int64(micros));
        }
        if let Some(stored) = self.stored_type().filter(|_| !value.is_null()) {
            return parse_stored_default(stored, value);
        }
        parse_iceberg_default_value(value, &iceberg_type_to_ir(&self.field_type)?)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSchema {
    #[serde(rename = "type", default = "default_struct_type")]
    pub schema_type: String,
    pub schema_id: i32,
    pub fields: Vec<IcebergField>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub identifier_field_ids: Vec<i32>,
}

fn default_struct_type() -> String {
    "struct".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionField {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_id: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_ids: Option<Vec<i32>>,
    pub field_id: i32,
    pub name: String,
    pub transform: String,
}

impl PartitionField {
    /// Only single-source transforms can be projected onto a source column.
    pub(super) fn single_source_id(&self) -> Option<i32> {
        self.source_id.filter(|_| self.source_ids.is_none())
    }

    pub(super) fn source<'a>(&self, sources: &'a [IcebergField]) -> Option<&'a IcebergField> {
        let id = self.single_source_id()?;
        sources.iter().find(|field| field.id == id)
    }

    pub(super) fn resolve<'a>(
        &self,
        sources: &'a [IcebergField],
    ) -> Option<(&'a IcebergField, PartitionTransform, DataType)> {
        let source = self.source(sources)?;
        let transform = PartitionTransform::parse(&self.transform)?;
        // Partition values execute in microseconds, so an identity value of a nanosecond source
        // could not be written back exactly.
        let lossy = transform == PartitionTransform::Identity
            && matches!(
                source.stored_type(),
                Some(StoredType::TimestampNanos { .. })
            );
        if lossy || !source.supports_transform(transform) {
            return None;
        }
        let result = transform
            .result_type(&iceberg_type_to_ir(&source.field_type).ok()?)
            .ok()?;
        Some((source, transform, result))
    }
}

/// V1 assigns partition field IDs by position, starting at 1000. Both table
/// metadata and manifest headers may omit these IDs.
fn fill_legacy_partition_field_ids(fields: &mut serde_json::Value) {
    if let Some(items) = fields.as_array_mut() {
        for (index, item) in items.iter_mut().enumerate() {
            if let Some(field) = item.as_object_mut() {
                field
                    .entry("field-id")
                    .or_insert_with(|| (1000 + index).into());
            }
        }
    }
}

pub(super) fn legacy_partition_fields(
    mut fields: serde_json::Value,
) -> serde_json::Result<Vec<PartitionField>> {
    fill_legacy_partition_field_ids(&mut fields);
    serde_json::from_value(fields)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PartitionField>,
}

impl PartitionSpec {
    /// An empty spec is writable. A spec with even one unknown field is read-only.
    pub(super) fn write_fields(&self, sources: &[IcebergField]) -> Option<Vec<PartitionConfig>> {
        self.fields
            .iter()
            .map(|field| {
                let (source, transform, _) = field.resolve(sources)?;
                Some(PartitionConfig {
                    source_col: source.name.clone(),
                    partition_field_name: field.name.clone(),
                    transform,
                })
            })
            .collect()
    }

    pub(super) fn validate_for_write(&self, schema: &IcebergSchema) -> exn::Result<(), IoError> {
        if let Some(field) = self
            .fields
            .iter()
            .find(|field| field.resolve(&schema.fields).is_none())
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot write unsupported Iceberg partition spec {} (field '{}', transform '{}')",
                self.spec_id, field.name, field.transform
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergSnapshot {
    pub snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot_id: Option<i64>,
    #[serde(default)]
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_id: Option<i32>,
    #[serde(default)]
    pub summary: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_row_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_rows: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct IcebergTableMetadata {
    pub format_version: i32,
    pub table_uuid: String,
    pub location: String,
    #[serde(default)]
    pub last_sequence_number: i64,
    pub last_updated_ms: i64,
    pub last_column_id: i32,
    pub current_schema_id: i32,
    pub schemas: Vec<IcebergSchema>,
    #[serde(default)]
    pub default_spec_id: i32,
    #[serde(default)]
    pub partition_specs: Vec<PartitionSpec>,
    #[serde(default)]
    pub properties: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    #[serde(default)]
    pub snapshots: Vec<IcebergSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_row_id: Option<i64>,
    /// Retain table-level metadata that this reader does not interpret.
    #[serde(flatten)]
    pub extra: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct MappedFieldEntry {
    #[serde(default)]
    fields: Vec<MappedFieldEntry>,
    field_id: Option<i32>,
    #[serde(default)]
    names: Vec<String>,
}

pub(super) fn read_write_options(
    properties: &HashMap<String, String>,
) -> exn::Result<SinkOptions, IoError> {
    fn number<T: std::str::FromStr>(value: &str, property: &str) -> exn::Result<T, IoError> {
        value.parse().map_err(|_| {
            IoError::data_corruption(format!("Invalid Iceberg property '{property}'")).into()
        })
    }
    let mut options = SinkOptions::default();
    if IcebergDataFormat::from_table_properties(properties) == IcebergDataFormat::Goose {
        options.format_options.insert(
            WRITE_FORMAT_DEFAULT.to_owned(),
            IcebergDataFormat::Goose.property_value().to_owned(),
        );
    }
    for (property, value) in properties {
        let Some(key) = property.strip_prefix("goose.write.") else {
            continue;
        };
        match key {
            "profile" => {
                options.profile = goose_ir::ParquetEncoderProfile::from_str_name(value)
                    .map_err(|e| IoError::data_corruption(e.to_string()))?
            }
            "compression" => options.compression = Some(value.clone()),
            "target_row_group_bytes" => {
                options.target_row_group_bytes = Some(number(value, property)?)
            }
            "target_column_chunk_bytes" => {
                options.target_column_chunk_bytes = Some(number(value, property)?)
            }
            "max_file_size_bytes" => options.max_file_size_bytes = Some(number(value, property)?),
            "row_group_rows" => options.row_group_rows = Some(number(value, property)?),
            _ => {
                if let Some(column) = key.strip_prefix("column.")
                    && let Some((name, kind @ ("encoding" | "compression"))) =
                        column.rsplit_once('.')
                {
                    if name.is_empty() {
                        exn::bail!(IoError::data_corruption(format!(
                            "Empty column name in Iceberg property '{property}'"
                        )));
                    }
                    let column = options.column_options.entry(name.into()).or_default();
                    if kind == "encoding" {
                        column.encoding = Some(value.clone());
                    } else {
                        column.compression = Some(value.clone());
                    }
                }
            }
        }
    }
    Ok(options)
}

/// Apache Iceberg table property naming the file format of newly written data files.
pub const WRITE_FORMAT_DEFAULT: &str = "write.format.default";

/// File format of an Apache Iceberg data file, as recorded in a manifest's `file_format`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IcebergDataFormat {
    #[default]
    Parquet,
    Goose,
}

impl IcebergDataFormat {
    /// Parses a `write.format.default` value, ignoring ASCII case.
    pub fn parse(value: &str) -> exn::Result<Self, IoError> {
        let value = value.trim();
        if value.eq_ignore_ascii_case("parquet") {
            Ok(Self::Parquet)
        } else if value.eq_ignore_ascii_case("goose") {
            Ok(Self::Goose)
        } else {
            exn::bail!(IoError::invalid_sql(format!(
                "Unsupported Iceberg data file format '{value}' for '{WRITE_FORMAT_DEFAULT}' \
                 (supported: parquet, goose)"
            )))
        }
    }

    /// The format new data files of a table use when validating explicit properties. An absent
    /// property selects Parquet.
    pub fn from_properties(properties: &HashMap<String, String>) -> exn::Result<Self, IoError> {
        properties
            .get(WRITE_FORMAT_DEFAULT)
            .map_or(Ok(Self::Parquet), |value| Self::parse(value))
    }

    /// The format an existing table's `write.format.default` selects for GooseDB writes. Unknown
    /// values recorded by external engines (such as `orc` or `avro`) fall back to `Parquet` so
    /// external tables remain readable and writable without rewriting table properties.
    pub fn from_table_properties(properties: &HashMap<String, String>) -> Self {
        match properties.get(WRITE_FORMAT_DEFAULT) {
            Some(value) if value.trim().eq_ignore_ascii_case("goose") => Self::Goose,
            _ => Self::Parquet,
        }
    }

    /// The format of a data file named by a manifest entry, or `None` for a format this
    /// reader cannot scan.
    pub fn of_manifest(file_format: &str) -> Option<Self> {
        if file_format.eq_ignore_ascii_case("PARQUET") {
            Some(Self::Parquet)
        } else if file_format.eq_ignore_ascii_case("GOOSE") {
            Some(Self::Goose)
        } else {
            None
        }
    }

    /// The format of a staged data file, chosen by its extension.
    pub fn of_path(path: &str) -> Self {
        if crate::goose_db::has_native_extension(path) {
            Self::Goose
        } else {
            Self::Parquet
        }
    }

    /// The `file_format` value a manifest records for this format.
    pub fn manifest_name(self) -> &'static str {
        match self {
            Self::Parquet => "PARQUET",
            Self::Goose => "GOOSE",
        }
    }

    /// The `write.format.default` property value of this format.
    pub fn property_value(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Goose => "goose",
        }
    }

    /// File name extension of data files in this format.
    pub fn extension(self) -> &'static str {
        self.property_value()
    }
}

/// Validates `options` against `schema` for an Iceberg write whose data files use either the
/// format named in `options.format_options["write.format.default"]` or `fallback_format`.
pub(super) fn validate_iceberg_write_options(
    options: &SinkOptions,
    schema: &goose_ir::Schema,
    fallback_format: Option<IcebergDataFormat>,
) -> exn::Result<(), IoError> {
    options
        .validate_iceberg_expected_snapshot()
        .map_err(|e| IoError::invalid_sql(e.to_string()))?;
    options
        .validate_iceberg_summary_properties()
        .map_err(|e| IoError::invalid_sql(e.to_string()))?;
    let format = match options.format_options.get(WRITE_FORMAT_DEFAULT) {
        Some(value) => IcebergDataFormat::parse(value)?,
        None => fallback_format.unwrap_or(IcebergDataFormat::Parquet),
    };
    match format {
        IcebergDataFormat::Parquet => {
            crate::AdaptiveEncoderConfig::from_sink_options(options).validate_for_schema(schema)
        }
        IcebergDataFormat::Goose => {
            crate::GooseWriteOptions::from_sink_options(options).validate_for_schema(schema)
        }
    }
}

/// Kind of named Apache Iceberg reference (`branch` or `tag`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergRefKind {
    Branch,
    Tag,
}

impl IcebergRefKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Branch => "branch",
            Self::Tag => "tag",
        }
    }
}

/// Selects which Iceberg snapshot to open for reading or cloning.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum IcebergSnapshotSelector {
    #[default]
    Current,
    SnapshotId(i64),
    TimestampMs(i64),
    Branch(String),
    Tag(String),
}

impl IcebergTableMetadata {
    /// A removed spec can hold the highest ID ever assigned to a partition field.
    pub(crate) fn last_partition_id(&self) -> exn::Result<i32, IoError> {
        let recorded = self
            .extra
            .get("last-partition-id")
            .map(|value| {
                value
                    .as_i64()
                    .and_then(|id| i32::try_from(id).ok())
                    .ok_or_else(|| IoError::data_corruption("Invalid Iceberg last-partition-id"))
            })
            .transpose()?
            .unwrap_or(999);
        Ok(self
            .partition_specs
            .iter()
            .flat_map(|spec| &spec.fields)
            .map(|field| field.field_id)
            .fold(recorded.max(999), i32::max))
    }

    /// The file format of new data files, from `write.format.default`.
    pub fn write_data_format(&self) -> exn::Result<IcebergDataFormat, IoError> {
        Ok(IcebergDataFormat::from_table_properties(&self.properties))
    }

    /// Records the data file format a writer requested through the `write.format.default`
    /// entry of `options.format_options`, rejecting a format this engine cannot write.
    pub(super) fn apply_requested_data_format(
        &mut self,
        options: &SinkOptions,
    ) -> exn::Result<(), IoError> {
        if let Some(value) = options.format_options.get(WRITE_FORMAT_DEFAULT) {
            let format = IcebergDataFormat::parse(value)?;
            self.properties.insert(
                WRITE_FORMAT_DEFAULT.to_owned(),
                format.property_value().to_owned(),
            );
        }
        Ok(())
    }

    pub(super) fn set_write_options(&mut self, options: &SinkOptions) {
        let keep_profile = self.properties.contains_key("goose.write.profile")
            && options.profile == Default::default();
        let mut put = |key: &str, value: String| {
            self.properties.insert(format!("goose.write.{key}"), value);
        };
        if !keep_profile {
            put("profile", options.profile.as_str().into());
        }
        if let Some(value) = &options.compression {
            put("compression", value.clone());
        }
        for (key, value) in [
            ("target_row_group_bytes", options.target_row_group_bytes),
            (
                "target_column_chunk_bytes",
                options.target_column_chunk_bytes,
            ),
            ("max_file_size_bytes", options.max_file_size_bytes),
            ("row_group_rows", options.row_group_rows.map(|n| n as u64)),
        ] {
            if let Some(n) = value {
                put(key, n.to_string());
            }
        }
        for (column, option) in &options.column_options {
            if let Some(v) = &option.encoding {
                put(&format!("column.{column}.encoding"), v.clone());
            }
            if let Some(v) = &option.compression {
                put(&format!("column.{column}.compression"), v.clone());
            }
        }
    }

    pub fn load_from_table_dir(table_dir: &Path) -> exn::Result<Self, IoError> {
        let (_, meta_path) = find_latest_metadata_file_with_version(&table_dir.join("metadata"))?;
        Self::load_from_file(&meta_path)
    }

    pub fn load_from_file(meta_path: &Path) -> exn::Result<Self, IoError> {
        let mut raw = String::new();
        std::io::Read::read_to_string(&mut crate::caching::hot_reader(meta_path)?, &mut raw)
            .map_err(|e| {
                IoError::data_corruption(format!(
                    "Failed to read metadata {}: {e}",
                    meta_path.display()
                ))
            })?;
        Self::parse_and_validate(&raw, &meta_path.to_string_lossy())
    }

    /// Loads and validates Iceberg TableMetadata JSON from an [`crate::ObjectStore`],
    /// routing through `CacheHint::HotMetadata` for `cache2` L1 caching.
    pub fn load_from_store(
        store: &std::sync::Arc<dyn crate::ObjectStore>,
        key: &str,
    ) -> exn::Result<Self, IoError> {
        let bytes = crate::caching::hot_bytes_from_store(store, key)?;
        let raw = std::str::from_utf8(&bytes).map_err(|e| {
            IoError::data_corruption(format!("Iceberg TableMetadata '{key}' is not UTF-8: {e}"))
        })?;
        Self::parse_and_validate(raw, key)
    }

    pub(super) fn parse_and_validate(raw: &str, label: &str) -> exn::Result<Self, IoError> {
        #[derive(Deserialize)]
        #[serde(rename_all = "kebab-case")]
        struct MetadataHeader {
            format_version: i32,
            default_spec_id: Option<i32>,
            partition_specs: Option<serde::de::IgnoredAny>,
        }

        let label = crate::redact_uri(label);
        let invalid = |e: serde_json::Error| {
            IoError::data_corruption(format!(
                "Failed to parse Iceberg TableMetadata {label}: {e}"
            ))
        };
        let header: MetadataHeader = serde_json::from_str(raw).map_err(invalid)?;
        let metadata: Self = if header.format_version == 1 {
            Self::parse_v1(raw)
        } else {
            serde_json::from_str(raw)
        }
        .map_err(invalid)?;
        if !(1..=3).contains(&metadata.format_version) {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Iceberg format version {} in {label}",
                metadata.format_version
            ))));
        }
        if metadata.format_version >= 2 {
            if header.default_spec_id.is_none() {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Iceberg v{} TableMetadata is missing required field 'default-spec-id' in {label}",
                    metadata.format_version
                ))));
            }
            if header.partition_specs.is_none() {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Iceberg v{} TableMetadata is missing required field 'partition-specs' in {label}",
                    metadata.format_version
                ))));
            }
        }
        let _ = metadata.active_partition_spec()?;
        if metadata.next_row_id.is_some_and(|id| id < 0)
            || (metadata.format_version == 3 && metadata.next_row_id.is_none())
        {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Invalid or missing Iceberg next-row-id in {label}"
            ))));
        }
        Ok(metadata)
    }

    fn parse_v1(raw: &str) -> serde_json::Result<Self> {
        let mut object: serde_json::Map<String, serde_json::Value> = serde_json::from_str(raw)?;
        // A v1 table without a UUID can be read but cannot supply a bound write target.
        object.entry("table-uuid").or_insert_with(|| "".into());
        if !object.contains_key("schemas")
            && let Some(mut schema) = object.remove("schema")
            && let Some(fields) = schema.as_object_mut()
        {
            let id = fields
                .entry("schema-id")
                .or_insert_with(|| 0.into())
                .clone();
            object.entry("current-schema-id").or_insert(id);
            object.insert("schemas".into(), serde_json::Value::Array(vec![schema]));
        }
        if let Some(specs) = object
            .get_mut("partition-specs")
            .and_then(serde_json::Value::as_array_mut)
        {
            for spec in specs {
                if let Some(fields) = spec.as_object_mut().and_then(|s| s.get_mut("fields")) {
                    fill_legacy_partition_field_ids(fields);
                }
            }
        }
        let mut metadata: Self = serde_json::from_value(serde_json::Value::Object(object))?;
        if let Some(fields) = metadata.extra.remove("partition-spec")
            && metadata.partition_specs.is_empty()
        {
            metadata.partition_specs.push(PartitionSpec {
                spec_id: metadata.default_spec_id,
                fields: legacy_partition_fields(fields)?,
            });
        }
        Ok(metadata)
    }

    pub fn current_schema(&self) -> exn::Result<&IcebergSchema, IoError> {
        self.schemas
            .iter()
            .find(|s| s.schema_id == self.current_schema_id)
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Iceberg TableMetadata is missing current-schema-id {}",
                    self.current_schema_id
                )))
            })
    }

    pub fn active_partition_spec(&self) -> exn::Result<Option<&PartitionSpec>, IoError> {
        if self.format_version < 2 && self.partition_specs.is_empty() {
            return Ok(None);
        }
        self.partition_specs
            .iter()
            .find(|s| s.spec_id == self.default_spec_id)
            .map(Some)
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Iceberg TableMetadata is missing default-spec-id {}",
                    self.default_spec_id
                )))
            })
    }

    pub fn resolve_snapshot(
        &self,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Option<&IcebergSnapshot>, IoError> {
        if let Some(id) = snapshot_id
            && id < 0
        {
            return Err(exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Iceberg snapshot ID {id}: must be non-negative"
            ))));
        }
        let target_id = match snapshot_id.or(self.current_snapshot_id) {
            Some(id) if id >= 0 => id,
            _ => return Ok(None),
        };
        self.snapshots
            .iter()
            .find(|s| s.snapshot_id == target_id)
            .map(Some)
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Snapshot id {target_id} not found in Iceberg metadata"
                )))
            })
    }

    /// Resolves the active snapshot at or before `timestamp_ms` (UTC epoch milliseconds).
    ///
    /// Follows Apache Iceberg history semantics:
    /// 1. When `snapshot-log` is present and non-empty, picks the latest log entry with
    ///    `entry.timestamp-ms <= timestamp_ms` and requires that snapshot to still exist in
    ///    `metadata.snapshots` (fail-closed if expired).
    /// 2. Otherwise falls back to the main-branch snapshot lineage (or all retained snapshots when
    ///    `current_snapshot_id` is unset) and selects the latest snapshot with
    ///    `snapshot.timestamp_ms <= timestamp_ms`.
    /// 3. Fails closed when no retained snapshot exists at or before `timestamp_ms`.
    pub fn resolve_snapshot_as_of_timestamp_ms(
        &self,
        timestamp_ms: i64,
    ) -> exn::Result<&IcebergSnapshot, IoError> {
        if let Some(log) = self
            .extra
            .get("snapshot-log")
            .and_then(serde_json::Value::as_array)
            && !log.is_empty()
        {
            let mut last_match: Option<(i64, i64)> = None;
            let mut earliest_ts: Option<i64> = None;
            for entry in log {
                let Some(entry_ts) = entry
                    .get("timestamp-ms")
                    .and_then(serde_json::Value::as_i64)
                else {
                    continue;
                };
                let Some(sid) = entry.get("snapshot-id").and_then(serde_json::Value::as_i64) else {
                    continue;
                };
                earliest_ts = Some(earliest_ts.map_or(entry_ts, |prev| prev.min(entry_ts)));
                if entry_ts <= timestamp_ms {
                    last_match = Some((entry_ts, sid));
                }
            }
            if let Some((matched_ts, sid)) = last_match {
                return self
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id == sid)
                    .ok_or_else(|| {
                        exn::Exn::new(IoError::data_corruption(format!(
                            "Iceberg snapshot {sid} (at {matched_ts} ms) for timestamp {timestamp_ms} ms has expired or is unavailable"
                        )))
                    });
            }
            if let Some(min_ts) = earliest_ts {
                return Err(exn::Exn::new(IoError::invalid_sql(format!(
                    "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms (earliest retained snapshot is at {min_ts} ms)"
                ))));
            }
        }

        if self.snapshots.is_empty() {
            return Err(exn::Exn::new(IoError::invalid_sql(format!(
                "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms: table has no snapshots"
            ))));
        }

        let candidates: Vec<(usize, &IcebergSnapshot)> =
            if let Some(cur_id) = self.current_snapshot_id.filter(|&id| id >= 0) {
                let by_id: HashMap<i64, (usize, &IcebergSnapshot)> = self
                    .snapshots
                    .iter()
                    .enumerate()
                    .map(|(idx, s)| (s.snapshot_id, (idx, s)))
                    .collect();
                let mut chain = Vec::new();
                let mut visited = std::collections::HashSet::new();
                let mut next = Some(cur_id);
                while let Some(id) = next {
                    if !visited.insert(id) {
                        break;
                    }
                    let Some(&(idx, snap)) = by_id.get(&id) else {
                        break;
                    };
                    chain.push((idx, snap));
                    next = snap.parent_snapshot_id.filter(|&p| p >= 0);
                }
                if chain.is_empty() {
                    self.snapshots.iter().enumerate().collect()
                } else {
                    chain
                }
            } else {
                self.snapshots.iter().enumerate().collect()
            };

        let mut earliest_ts = i64::MAX;
        let mut best: Option<(usize, &IcebergSnapshot)> = None;
        for (idx, snap) in candidates {
            earliest_ts = earliest_ts.min(snap.timestamp_ms);
            if snap.timestamp_ms <= timestamp_ms {
                let replace = match best {
                    None => true,
                    Some((best_idx, best_snap)) => {
                        (snap.timestamp_ms, snap.sequence_number, idx)
                            > (best_snap.timestamp_ms, best_snap.sequence_number, best_idx)
                    }
                };
                if replace {
                    best = Some((idx, snap));
                }
            }
        }
        best.map(|(_, snap)| snap).ok_or_else(|| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "No Iceberg snapshot exists at or before timestamp {timestamp_ms} ms (earliest retained snapshot is at {earliest_ts} ms)"
            )))
        })
    }

    /// Resolves a named Apache Iceberg branch or tag reference from `metadata.refs`.
    ///
    /// Per the Iceberg v2/v3 specification, when `ref_name == "main"` and no explicit `"main"`
    /// entry exists in `refs`, falls back to `current-snapshot-id` unless `expected_kind` is
    /// `Some(`[`IcebergRefKind::Tag`]`)`. Fails closed when the reference is missing, has a
    /// mismatched type, or points to an expired snapshot.
    pub fn resolve_snapshot_ref(
        &self,
        ref_name: &str,
        expected_kind: Option<IcebergRefKind>,
    ) -> exn::Result<Option<&IcebergSnapshot>, IoError> {
        let trimmed = ref_name.trim();
        if trimmed.is_empty() || trimmed != ref_name {
            exn::bail!(IoError::invalid_sql(format!(
                "Invalid Iceberg ref name '{ref_name}'"
            )));
        }
        let kind_label = expected_kind.map_or("ref", IcebergRefKind::as_str);
        if let Some(entry) = self
            .extra
            .get("refs")
            .and_then(serde_json::Value::as_object)
            .and_then(|refs| refs.get(ref_name))
        {
            let obj = entry.as_object().ok_or_else(|| {
                IoError::data_corruption(format!("Invalid Iceberg ref entry for '{ref_name}'"))
            })?;
            let actual_kind = match obj.get("type").and_then(serde_json::Value::as_str) {
                Some("branch") => IcebergRefKind::Branch,
                Some("tag") => IcebergRefKind::Tag,
                other => {
                    exn::bail!(IoError::data_corruption(format!(
                        "Invalid Iceberg ref type {other:?} for '{ref_name}'"
                    )));
                }
            };
            if let Some(expected) = expected_kind
                && actual_kind != expected
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Iceberg ref '{ref_name}' is a {}, not a {}",
                    actual_kind.as_str(),
                    expected.as_str()
                )));
            }
            let snap_id = obj
                .get("snapshot-id")
                .and_then(serde_json::Value::as_i64)
                .filter(|&id| id >= 0)
                .ok_or_else(|| {
                    IoError::data_corruption(format!(
                        "Iceberg ref '{ref_name}' is missing a valid snapshot-id"
                    ))
                })?;
            return self.resolve_snapshot(Some(snap_id));
        }
        if ref_name == "main" && expected_kind != Some(IcebergRefKind::Tag) {
            return self.resolve_snapshot(None);
        }
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg {kind_label} '{ref_name}' not found"
        )))
    }

    pub fn resolve_selector(
        &self,
        selector: IcebergSnapshotSelector,
    ) -> exn::Result<Option<&IcebergSnapshot>, IoError> {
        match selector {
            IcebergSnapshotSelector::Current => self.resolve_snapshot(None),
            IcebergSnapshotSelector::SnapshotId(id) => self.resolve_snapshot(Some(id)),
            IcebergSnapshotSelector::TimestampMs(ts_ms) => {
                self.resolve_snapshot_as_of_timestamp_ms(ts_ms).map(Some)
            }
            IcebergSnapshotSelector::Branch(name) => {
                self.resolve_snapshot_ref(&name, Some(IcebergRefKind::Branch))
            }
            IcebergSnapshotSelector::Tag(name) => {
                self.resolve_snapshot_ref(&name, Some(IcebergRefKind::Tag))
            }
        }
    }

    /// Parses `schema.name-mapping.default` (used by external engines for Parquet files
    /// written without embedded `PARQUET:field_id`) into `column_name -> field_id`.
    /// Returns `Ok(None)` only when the property is absent; an explicit mapping whose
    /// entries all omit `field-id` (or `"[]"`) returns `Ok(Some(empty))` so callers do
    /// not fall back to positional IDs or column names.
    pub fn name_mapping(&self) -> exn::Result<Option<HashMap<String, i32>>, IoError> {
        let Some(raw) = self.properties.get("schema.name-mapping.default") else {
            return Ok(None);
        };
        let entries: Vec<MappedFieldEntry> = serde_json::from_str(raw).map_err(|e| {
            IoError::data_corruption(format!("Invalid schema.name-mapping.default JSON: {e}"))
        })?;
        let mut map = HashMap::new();
        let mut pending: Vec<_> = entries.into_iter().map(|entry| (None, entry)).collect();
        while let Some((parent, entry)) = pending.pop() {
            if let Some(fid) = entry.field_id {
                for name in entry.names {
                    let key =
                        parent.map_or_else(|| name.clone(), |id| child_mapping_key(id, &name));
                    if map.insert(key, fid).is_some_and(|existing| existing != fid) {
                        return Err(exn::Exn::new(IoError::cas_conflict(format!(
                            "Conflicting Iceberg name mapping for {name}"
                        ))));
                    }
                }
                pending.extend(entry.fields.into_iter().map(|field| (Some(fid), field)));
            }
        }
        Ok(Some(map))
    }
}

/// Child names are scoped to a parent field ID. The separator distinguishes them from root names.
pub(crate) fn child_mapping_key(parent: i32, name: &str) -> String {
    format!("\0{parent}/{name}")
}

pub(crate) fn is_metadata_marker(name: &str) -> bool {
    name == "version-hint.text" || name.ends_with(".metadata.json")
}

/// Returns `true` if `dir` looks like a local Apache Iceberg table directory
/// (contains `metadata/version-hint.text` or any `metadata/*.metadata.json` file).
pub fn is_iceberg_table_dir(dir: &Path) -> bool {
    try_is_iceberg_table_dir(dir).unwrap_or(false)
}

pub fn try_is_iceberg_table_dir(dir: &Path) -> exn::Result<bool, IoError> {
    let meta_dir = dir.join("metadata");
    let entries = match crate::local_io::read_dir(&meta_dir) {
        Ok(entries) => entries,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return Ok(false);
        }
        Err(error) => return Err(crate::local_access_error(&meta_dir, error).into()),
    };
    for entry in entries {
        let entry = entry.map_err(|error| crate::local_access_error(&meta_dir, error))?;
        if entry.file_name().to_str().is_some_and(is_metadata_marker) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Parses an Iceberg metadata filename into its numeric metadata version.
/// Supports:
/// - `v1.metadata.json`, `v42.metadata.json` (Hadoop catalog / Goose)
/// - `00001-<uuid>.metadata.json`
/// - `1.metadata.json`
pub fn parse_metadata_filename_version(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".metadata.json")?;
    if let Some(rest) = stem.strip_prefix('v')
        && !rest.is_empty()
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        return rest.parse::<u64>().ok();
    }
    if !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit()) {
        return stem.parse::<u64>().ok();
    }
    if let Some((prefix, _suffix)) = stem.split_once('-')
        && !prefix.is_empty()
        && prefix.bytes().all(|b| b.is_ascii_digit())
    {
        return prefix.parse::<u64>().ok();
    }
    None
}

// Catalog metadata is staged before the conditional commit. Its version is
// eligible for directory discovery only when the winning commit names it.
pub(super) fn catalog_metadata_version(name: &str) -> Option<u64> {
    let stem = name
        .strip_prefix("catalog-v")?
        .strip_suffix(".metadata.json")?;
    stem.split_once('-')?.0.parse().ok()
}

/// A staged catalog file reserves its number even before it becomes readable.
pub(super) fn physical_metadata_version(name: &str) -> Option<u64> {
    parse_metadata_filename_version(name).or_else(|| catalog_metadata_version(name))
}

/// Select by numeric version first. A hint can identify a file within a version
/// or supply a candidate if the listing is empty.
fn select_metadata_file(
    names: impl Iterator<Item = String>,
    hint: Option<&str>,
    hint_path: &str,
    exists: impl Fn(&str) -> exn::Result<bool, IoError>,
    timestamp: impl Fn(&str) -> exn::Result<i64, IoError>,
) -> exn::Result<Option<(u64, String)>, IoError> {
    let mut hinted = Vec::new();
    if let Some(hint) = hint.map(str::trim) {
        if hint.contains(['/', '\\']) {
            exn::bail!(IoError::data_corruption(format!(
                "Iceberg metadata hint in {hint_path} must be a filename"
            )));
        }
        if hint.ends_with(".metadata.json") {
            hinted.push(hint.to_owned());
        } else if let Ok(version) = hint.strip_prefix('v').unwrap_or(hint).parse::<u64>() {
            hinted.push(format!("v{version}.metadata.json"));
            hinted.push(format!("{version}.metadata.json"));
        }
    }
    let mut candidates: Vec<_> = names
        .filter_map(|name| {
            let version = parse_metadata_filename_version(&name).or_else(|| {
                hinted
                    .contains(&name)
                    .then(|| catalog_metadata_version(&name).unwrap_or(0))
            })?;
            Some((version, name))
        })
        .collect();
    if candidates.is_empty() {
        for name in hinted {
            if exists(&name)? {
                return Ok(Some((physical_metadata_version(&name).unwrap_or(0), name)));
            }
        }
        return Ok(None);
    }
    let version = candidates.iter().map(|(v, _)| *v).max().unwrap();
    candidates.retain(|(v, _)| *v == version);
    for hint in hinted {
        if candidates.iter().any(|(_, name)| *name == hint) {
            return Ok(Some((version, hint)));
        }
    }
    if candidates.len() == 1 {
        return Ok(candidates.pop());
    }

    let mut latest = None;
    for (_, name) in candidates {
        let key = (timestamp(&name)?, name);
        if latest.as_ref().is_none_or(|prev| prev < &key) {
            latest = Some(key);
        }
    }
    Ok(latest.map(|(_, name)| (version, name)))
}

pub(super) fn local_metadata_names(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
) -> exn::Result<Vec<String>, IoError> {
    policy.check_path(meta_dir)?;
    let entries = match crate::local_io::read_dir(meta_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => exn::bail!(IoError::internal(format!(
            "Failed to list {}: {e}",
            meta_dir.display()
        ))),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| IoError::internal(e.to_string()))?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if !name.ends_with(".metadata.json") {
            continue;
        }
        let path = entry.path();
        policy.check_path(&path)?;
        let is_file = match entry.file_type() {
            Ok(ft) if ft.is_file() => true,
            Ok(ft) if ft.is_symlink() => path.is_file(),
            Ok(_) => false,
            Err(_) => path.is_file(),
        };
        if is_file {
            names.push(name.to_owned());
        }
    }
    Ok(names)
}

pub(super) fn remote_metadata_names(
    store: &crate::OpenDalObjectStore,
    prefix: &str,
) -> exn::Result<Vec<String>, IoError> {
    let entries = {
        let store = store.clone();
        let prefix = prefix.to_owned();
        match crate::run_io(async move { store.list_entries(&prefix, false).await }) {
            Ok(entries) => entries,
            Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => Vec::new(),
            Err(e) => return Err(e),
        }
    };
    let names: Vec<String> = entries
        .into_iter()
        .filter(|e| !e.is_dir)
        .filter_map(|e| e.uri.rsplit('/').next().map(str::to_owned))
        .collect();
    Ok(names)
}

pub(super) fn discover_local_metadata(
    meta_dir: &Path,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    // Catalog probes and writers need to distinguish an absent standalone commit.
    discover_local_metadata_impl(meta_dir, &crate::LocalPathPolicy::Unrestricted, false)
}

pub(super) fn discover_local_metadata_checked(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    discover_local_metadata_impl(meta_dir, policy, true)
}

fn discover_local_metadata_impl(
    meta_dir: &Path,
    policy: &crate::LocalPathPolicy,
    standalone_read: bool,
) -> exn::Result<Option<(u64, PathBuf)>, IoError> {
    let names = local_metadata_names(meta_dir, policy)?;
    let hint_path = meta_dir.join("version-hint.text");
    let hint = match crate::local_io::AdmittedFile::open(&hint_path).and_then(|mut file| {
        let mut hint = String::new();
        std::io::Read::read_to_string(&mut file, &mut hint)?;
        Ok(hint)
    }) {
        Ok(hint) => Some(hint),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => exn::bail!(IoError::data_corruption(format!(
            "Failed to read Iceberg version hint {}: {e}",
            hint_path.display()
        ))),
    };
    let managed = standalone_read
        && hint.is_none()
        && names.iter().any(|name| {
            catalog_metadata_version(name).is_some()
                || name
                    .strip_prefix('v')
                    .and_then(|s| s.strip_suffix(".metadata.json"))
                    .and_then(|s| s.split_once('-'))
                    .is_some_and(|(version, id)| version.parse::<u64>().is_ok() && !id.is_empty())
        });
    let selected = select_metadata_file(
        names.into_iter(),
        hint.as_deref(),
        &hint_path.to_string_lossy(),
        |name| Ok(meta_dir.join(name).is_file()),
        |name| Ok(IcebergTableMetadata::load_from_file(&meta_dir.join(name))?.last_updated_ms),
    )?;
    if selected.is_none() && managed {
        exn::bail!(IoError::invalid_sql(
            "Found catalog-managed Iceberg metadata (vNNNNN-*.metadata.json) without version-hint.text. Query <catalog>.<namespace>.<table> or pass the explicit path to a committed metadata JSON file"
        ));
    }
    if selected.is_none() && hint.is_some() {
        exn::bail!(IoError::data_corruption(format!(
            "Iceberg version hint has no matching metadata in {}",
            meta_dir.display()
        )));
    }
    Ok(selected.map(|(ver, name)| (ver, meta_dir.join(name))))
}

pub fn find_latest_metadata_file_with_version(
    meta_dir: &Path,
) -> exn::Result<(u64, PathBuf), IoError> {
    discover_local_metadata_checked(meta_dir, &crate::LocalPathPolicy::Unrestricted)?.ok_or_else(
        || {
            exn::Exn::new(IoError::data_corruption(format!(
                "No Iceberg *.metadata.json found in {}",
                meta_dir.display()
            )))
        },
    )
}

/// Reads an explicit metadata object exactly, or discovers the current metadata at a table root.
pub fn find_latest_metadata_location_in_store(
    store: &crate::OpenDalObjectStore,
    table_location: &str,
) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
    let trimmed = table_location.trim_end_matches('/');
    let read = |uri: &str| -> exn::Result<Option<_>, IoError> {
        let store = store.clone();
        let uri = uri.to_owned();
        match crate::run_io(async move { store.read_all(&uri).await }) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => Ok(None),
            Err(e) => Err(e),
        }
    };
    let parse = |bytes: &[u8], uri: &str| {
        let raw = std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!(
                "Iceberg metadata {} is not UTF-8: {e}",
                crate::redact_uri(uri)
            ))
        })?;
        IcebergTableMetadata::parse_and_validate(raw, uri)
    };
    if trimmed.ends_with(".json") {
        let Some(bytes) = read(trimmed)? else {
            return Ok(None);
        };
        let ver = trimmed
            .rsplit('/')
            .next()
            .and_then(physical_metadata_version)
            .unwrap_or(1);
        return Ok(Some((ver, trimmed.to_owned(), parse(&bytes, trimmed)?)));
    }
    let prefix = format!("{trimmed}/metadata/");
    let names = remote_metadata_names(store, &prefix)?;
    // A catalog writer publishes a filename hint only after its commit succeeds.
    let versions: Vec<u64> = names
        .iter()
        .filter_map(|name| parse_metadata_filename_version(name))
        .collect();
    let highest = versions.iter().copied().max();
    let highest_ties = versions.iter().filter(|v| Some(**v) == highest).count();
    let hint_is_load_bearing = versions.is_empty()
        || highest_ties > 1
        || names
            .iter()
            .any(|name| catalog_metadata_version(name).is_some());
    let hint_path = format!("{prefix}version-hint.text");
    let hinted = if hint_is_load_bearing {
        read(&hint_path)?
    } else {
        None
    };
    let hint_path = crate::redact_uri(&hint_path);
    let hint = hinted
        .as_deref()
        .map(std::str::from_utf8)
        .transpose()
        .map_err(|e| {
            IoError::data_corruption(format!("Invalid Iceberg version hint {hint_path}: {e}"))
        })?;
    let load = |uri: &str| {
        let store = store.clone();
        let uri_owned = uri.to_owned();
        let bytes = crate::run_io(async move { store.read_all(&uri_owned).await })?;
        parse(&bytes, uri)
    };
    let selected = select_metadata_file(
        names.into_iter(),
        hint,
        &hint_path,
        |name| Ok(read(&format!("{prefix}{name}"))?.is_some()),
        |name| Ok(load(&format!("{prefix}{name}"))?.last_updated_ms),
    )?;
    let Some((ver, name)) = selected else {
        if hint.is_some() {
            exn::bail!(IoError::data_corruption(format!(
                "Iceberg version hint {hint_path} has no matching metadata"
            )));
        }
        return Ok(None);
    };
    let uri = format!("{prefix}{name}");
    let meta = load(&uri)?;
    Ok(Some((ver, uri, meta)))
}

pub fn iceberg_type_to_ir(t: &serde_json::Value) -> exn::Result<DataType, IoError> {
    let Some(s) = t.as_str() else {
        if matches!(
            t.get("type").and_then(|v| v.as_str()),
            Some("struct" | "list" | "map")
        ) {
            return Ok(DataType::Variant);
        }
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported complex Iceberg type {t}"
        ))));
    };
    match s.to_ascii_lowercase().as_str() {
        "boolean" => Ok(DataType::Boolean),
        "int" => Ok(DataType::Int32),
        "long" | "time" => Ok(DataType::Int64),
        "float" => Ok(DataType::Float32),
        "double" => Ok(DataType::Float64),
        "string" => Ok(DataType::Utf8),
        "binary" => Ok(DataType::Binary),
        "variant" => Ok(DataType::Variant),
        "date" => Ok(DataType::Date32),
        "timestamp" | "timestamptz" => Ok(DataType::TimestampMicros),
        d if d.starts_with("decimal(") && d.ends_with(')') => {
            let (p, s) = d[8..d.len() - 1]
                .split_once(',')
                .ok_or_else(|| IoError::data_corruption("Invalid Iceberg decimal"))?;
            goose_ir::decimal::decimal_type(
                p.trim()
                    .parse()
                    .map_err(|_| IoError::data_corruption("Invalid precision"))?,
                s.trim()
                    .parse()
                    .map_err(|_| IoError::data_corruption("Invalid scale"))?,
            )
            .map_err(|e| exn::Exn::new(IoError::from(e)))
        }
        other => StoredType::parse(other)
            .map(StoredType::execution_type)
            .ok_or_else(|| {
                IoError::data_corruption(format!("Unsupported Iceberg type '{other}'")).into()
            }),
    }
}

pub fn ir_type_to_iceberg(dt: &DataType) -> exn::Result<String, IoError> {
    match dt {
        DataType::Boolean => Ok("boolean".into()),
        DataType::Int32 => Ok("int".into()),
        DataType::Binary => Ok("binary".into()),
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => exn::bail!(IoError::invalid_sql(format!(
            "Iceberg schemas do not support {dt}"
        ))),
        DataType::Int64 => Ok("long".into()),
        DataType::Float32 => Ok("float".into()),
        DataType::Float64 => Ok("double".into()),
        DataType::Utf8 => Ok("string".into()),
        DataType::Variant => Ok("variant".into()),
        DataType::Date32 => Ok("date".into()),
        DataType::TimestampMicros => Ok("timestamp".into()),
        DataType::Decimal(p, s) => Ok(format!("decimal({p},{s})")),
        DataType::Null => Err(exn::Exn::new(IoError::data_corruption(
            "Cannot represent Null type in Iceberg schema",
        ))),
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Iceberg schemas do not support {dt}"
        ))),
    }
}

pub fn iceberg_schema_to_ir(
    schema: &IcebergSchema,
) -> exn::Result<(Schema, HashMap<i32, usize>), IoError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    let mut id_to_idx = HashMap::with_capacity(schema.fields.len());
    for (idx, f) in schema.fields.iter().enumerate() {
        let dt = iceberg_type_to_ir(&f.field_type)?;
        fields.push(Field::new(f.name.clone(), dt, !f.required));
        id_to_idx.insert(f.id, idx);
    }
    Ok((Schema::new(fields), id_to_idx))
}

/// Parses an Iceberg v3 JSON `initial-default` / `write-default` value into a `ScalarValue`.
pub fn parse_iceberg_default_value(
    val: &serde_json::Value,
    dt: &DataType,
) -> exn::Result<ScalarValue, IoError> {
    if val.is_null() {
        return Ok(ScalarValue::Null(dt.clone()));
    }
    match dt {
        DataType::Boolean => val.as_bool().map(ScalarValue::Boolean).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg boolean default {val}"
            )))
        }),
        DataType::Binary => {
            let text = val.as_str().ok_or_else(|| {
                IoError::data_corruption("Expected Iceberg binary default string")
            })?;
            Ok(ScalarValue::Binary(
                goose_ir::types::decode_hex(text).map_err(IoError::from)?,
            ))
        }
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => exn::bail!(IoError::data_corruption(format!(
            "Invalid Iceberg type {dt}"
        ))),
        DataType::Int32 => val
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(ScalarValue::Int32)
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg int default {val}"
                )))
            }),
        DataType::Int64 => val.as_i64().map(ScalarValue::Int64).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg long default {val}"
            )))
        }),
        DataType::Float32 => val
            .as_f64()
            .map(|v| ScalarValue::Float32(v as f32))
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg float default {val}"
                )))
            }),
        DataType::Decimal(p, s) => goose_ir::decimal::parse(
            val.as_str()
                .ok_or_else(|| IoError::data_corruption("Expected decimal string"))?,
            *p,
            *s,
        )
        .map_err(|e| exn::Exn::new(IoError::from(e))),
        DataType::Float64 => val.as_f64().map(ScalarValue::Float64).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg double default {val}"
            )))
        }),
        DataType::Utf8 => val
            .as_str()
            .map(|s| ScalarValue::Utf8(s.to_string()))
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg string default {val}"
                )))
            }),
        DataType::Variant => Ok(ScalarValue::Variant(
            crate::parquet_variant::serde_json_to_variant_value(val)?,
        )),
        DataType::Date32 => {
            if let Some(s) = val.as_str() {
                let date = s
                    .parse::<jiff::civil::Date>()
                    .map_err(|e| IoError::data_corruption(e.to_string()))?;
                let days = date
                    .since(jiff::civil::date(1970, 1, 1))
                    .map_err(|e| IoError::data_corruption(e.to_string()))?
                    .get_days();
                Ok(ScalarValue::Date32(days))
            } else if let Some(d) = val.as_i64().and_then(|v| i32::try_from(v).ok()) {
                Ok(ScalarValue::Date32(d))
            } else {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg date default {val}"
                ))))
            }
        }
        DataType::TimestampMicros => {
            if let Some(us) = val.as_i64() {
                Ok(ScalarValue::TimestampMicros(us))
            } else if let Some(s) = val.as_str() {
                parse_iso_timestamp_micros(s).map(ScalarValue::TimestampMicros)
            } else {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg timestamp default {val}"
                ))))
            }
        }
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
        _ => exn::bail!(IoError::data_corruption(format!(
            "Invalid Iceberg type {dt}"
        ))),
    }
}

/// Parses the default of a type whose stored form differs from its execution type.
fn parse_stored_default(
    stored: StoredType,
    value: &serde_json::Value,
) -> exn::Result<ScalarValue, IoError> {
    let parsed = match (stored, value.as_str()) {
        (StoredType::Uuid, Some(text)) => parse_uuid(text).and_then(|id| stored.decode(&id)),
        (StoredType::Fixed(_), Some(text)) => goose_ir::types::decode_hex(text)
            .ok()
            .and_then(|bytes| stored.decode(&bytes)),
        (StoredType::TimestampNanos { .. }, Some(text)) => Some(ScalarValue::TimestampMicros(
            parse_iso_timestamp_micros(text)?,
        )),
        (StoredType::TimestampNanos { .. }, None) => value
            .as_i64()
            .map(|nanos| ScalarValue::TimestampMicros(nanos_to_micros(nanos))),
        _ => None,
    };
    parsed.ok_or_else(|| {
        IoError::data_corruption(format!("Invalid Iceberg {} default {value}", stored.name()))
            .into()
    })
}

fn parse_iso_timestamp_micros(raw: &str) -> exn::Result<i64, IoError> {
    let raw = raw.trim();
    // Round down, as stored nanosecond values do, rather than toward the epoch.
    let micros = |ts: jiff::Timestamp| ts.as_nanosecond().div_euclid(1_000) as i64;
    if let Ok(ts) = raw.parse::<jiff::Timestamp>() {
        return Ok(micros(ts));
    }
    if let Ok(naive) = raw.parse::<jiff::civil::DateTime>()
        && let Ok(ts) = jiff::tz::Offset::UTC.to_timestamp(naive)
    {
        return Ok(micros(ts));
    }
    Err(exn::Exn::new(IoError::data_corruption(format!(
        "Invalid ISO-8601 timestamp '{raw}'"
    ))))
}

/// Converts a local filesystem path into a canonical `file:///...` URI suitable for
/// cross-engine Apache Iceberg metadata, manifest lists, manifests, and Puffin files.
pub fn path_to_file_uri(path: &Path) -> exn::Result<String, IoError> {
    let abs = canonicalize_best_effort(path)?;
    let path_str = abs
        .to_str()
        .ok_or_else(|| IoError::data_corruption("Iceberg table path is not valid UTF-8"))?;
    #[cfg(windows)]
    let normalized: std::borrow::Cow<'_, str> =
        if let Some(unc) = path_str.strip_prefix(r"\\?\UNC\") {
            std::borrow::Cow::Owned(format!("//{}", unc.replace('\\', "/")))
        } else if let Some(local) = path_str.strip_prefix(r"\\?\") {
            std::borrow::Cow::Owned(local.replace('\\', "/"))
        } else {
            std::borrow::Cow::Owned(path_str.replace('\\', "/"))
        };
    #[cfg(not(windows))]
    let normalized = std::borrow::Cow::Borrowed(path_str);
    let encoded = percent_encode_uri_path(&normalized);
    if encoded.starts_with("//") {
        Ok(format!("file:{encoded}"))
    } else if encoded.starts_with('/') {
        Ok(format!("file://{encoded}"))
    } else {
        Ok(format!("file:///{encoded}"))
    }
}

fn canonicalize_best_effort(path: &Path) -> exn::Result<PathBuf, IoError> {
    let abs = goose_ir::GlobalContext::current()
        .absolute_path(path)
        .map_err(|e| crate::local_access_error(path, e))?;
    if let Ok(canon) = abs.canonicalize() {
        return Ok(canon);
    }
    let mut existing = abs.clone();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        if !existing.pop() {
            break;
        }
    }
    let mut out = existing.canonicalize().unwrap_or(existing);
    for part in tail.into_iter().rev() {
        out.push(part);
    }
    Ok(normalize_lexical_path(&out))
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Strips `file://localhost`, `file://`, or single-slash `file:` (Java `URI.toString()`)
/// while preserving the leading `/` on Unix paths.
pub(crate) fn strip_file_uri_scheme(raw: &str) -> &str {
    if raw.starts_with("file://localhost/") {
        return &raw["file://localhost".len()..];
    }
    if let Some(rest) = raw.strip_prefix("file://") {
        return rest;
    }
    if raw.starts_with("file:/") {
        return &raw["file:".len()..];
    }
    raw
}

pub(crate) fn local_iceberg_path(value: &str) -> PathBuf {
    if value.starts_with("file:") {
        let decoded = crate::percent::decode_lossy(strip_file_uri_scheme(value));
        let bytes = decoded.as_bytes();
        if cfg!(windows)
            && bytes.len() >= 3
            && bytes[0] == b'/'
            && bytes[1].is_ascii_alphabetic()
            && bytes[2] == b':'
        {
            PathBuf::from(&decoded[1..])
        } else {
            PathBuf::from(decoded)
        }
    } else {
        PathBuf::from(value)
    }
}

pub fn resolve_iceberg_path(table_dir: &Path, raw: &str) -> PathBuf {
    resolve_iceberg_path_with_location(table_dir, None, raw)
}

pub fn resolve_iceberg_path_with_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
) -> PathBuf {
    // A file URI is encoded exactly once. A plain filesystem path may contain literal percent
    // signs.
    let raw_path = local_iceberg_path(raw);
    if !raw_path.is_absolute() {
        return table_dir.join(raw_path);
    }
    if raw_path.exists() {
        return raw_path;
    }
    if let Some(loc) = table_location
        && let Ok(suffix) = raw_path.strip_prefix(local_iceberg_path(loc))
    {
        let relocated = table_dir.join(suffix);
        if relocated.exists() {
            return relocated;
        }
    }
    // Legacy metadata may have been copied with a table location that was already rewritten.
    for ancestor in raw_path.ancestors() {
        if matches!(
            ancestor.file_name().and_then(|n| n.to_str()),
            Some("data" | "metadata")
        ) && let Some(parent) = ancestor.parent()
            && let Ok(suffix) = raw_path.strip_prefix(parent)
        {
            let relocated = table_dir.join(suffix);
            if relocated.exists() {
                return relocated;
            }
        }
    }
    raw_path
}

/// Resolves an Iceberg metadata, manifest, delete, or data file location into a forward-slash
/// object key / URI. Preserves remote URIs (`s3://`, `gs://`, `az://`, `http(s)://`) intact
/// without touching OS filesystem APIs.
pub fn resolve_iceberg_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
) -> String {
    if crate::is_remote_uri(raw) {
        return raw.to_owned();
    }
    if let Some(loc) = table_location
        && crate::is_remote_uri(loc)
        && !raw.starts_with('/')
        && !raw.starts_with("file:")
    {
        return format!(
            "{}/{}",
            loc.trim_end_matches('/'),
            raw.trim_start_matches('/')
        );
    }
    resolve_iceberg_path_with_location(table_dir, table_location, raw)
        .to_string_lossy()
        .into_owned()
}

/// Resolves an Iceberg metadata, manifest, data, or delete file location and enforces
/// `policy` plus scheme containment: a remote table (`s3://`, `gs://`, `az://`, `http(s)://`)
/// may never dereference a local filesystem path or `file://` URI, and every resolved path
/// must satisfy `policy.check_read_path`.
pub(crate) fn resolve_checked_iceberg_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
    policy: &crate::LocationPolicy,
) -> exn::Result<String, IoError> {
    let table_is_remote = table_location.is_some_and(crate::is_remote_uri);
    let resolved = resolve_iceberg_location(table_dir, table_location, raw);
    if table_is_remote && !crate::is_remote_uri(&resolved) {
        exn::bail!(IoError::access_denied(format!(
            "Remote Iceberg table cannot reference local path '{}'",
            crate::redact_uri(raw)
        )));
    }
    policy.check_concrete_read_path(&resolved)?;
    Ok(resolved)
}
