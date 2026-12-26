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
use std::path::Path;

use goose_ir::DataType;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;
use goose_ir::plan::IcebergTemporalType;
use serde::Deserialize;
use serde::Serialize;

use super::stored_type::StoredType;
use crate::IoError;
pub use crate::child_uri;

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

mod discovery;
mod paths;
mod types;

pub(crate) use discovery::child_mapping_key;
pub(crate) use discovery::discover_local_metadata;
pub(crate) use discovery::discover_local_metadata_checked;
pub use discovery::find_latest_metadata_file_with_version;
pub use discovery::find_latest_metadata_location_in_store;
pub use discovery::is_iceberg_table_dir;
pub(crate) use discovery::is_metadata_marker;
pub use discovery::parse_metadata_filename_version;
pub use discovery::try_is_iceberg_table_dir;
pub(crate) use paths::local_iceberg_path;
pub use paths::path_to_file_uri;
pub(crate) use paths::resolve_checked_iceberg_location;
pub use paths::resolve_iceberg_location;
pub use paths::resolve_iceberg_path;
pub use paths::resolve_iceberg_path_with_location;
pub use types::iceberg_schema_to_ir;
pub use types::iceberg_type_to_ir;
pub use types::ir_type_to_iceberg;
pub use types::parse_iceberg_default_value;
use types::parse_stored_default;
