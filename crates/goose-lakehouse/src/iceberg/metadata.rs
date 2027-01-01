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

pub use goose_iceberg_spec::Field as IcebergField;
use goose_iceberg_spec::IcebergType;
pub use goose_iceberg_spec::PartitionField;
pub use goose_iceberg_spec::PartitionSpec;
pub use goose_iceberg_spec::Schema as IcebergSchema;
pub use goose_iceberg_spec::Snapshot as IcebergSnapshot;
pub use goose_iceberg_spec::SnapshotRefKind as IcebergRefKind;
pub use goose_iceberg_spec::SnapshotSelector as IcebergSnapshotSelector;
pub(crate) use goose_iceberg_spec::legacy_partition_fields;
pub use goose_io::child_uri;
use goose_ir::DataType;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::PartitionTransformExt;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;
use goose_ir::plan::IcebergTemporalType;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::IoError;
pub use crate::iceberg::stored_type::IcebergBounds;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;

pub(crate) fn temporal_columns(fields: &[IcebergField]) -> BTreeMap<String, IcebergTemporalType> {
    fields
        .iter()
        .filter_map(|field| field.temporal_type().map(|ty| (field.name.clone(), ty)))
        .collect()
}

/// Nested fields read as Variant, whose primitive encoding cannot retain their field IDs.
pub(crate) fn reject_nested_fields(fields: &[IcebergField]) -> exn::Result<(), IoError> {
    if let Some(field) = fields.iter().find(|f| f.ty.as_primitive().is_none()) {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot write nested Iceberg column '{}' as Variant",
            field.name
        )));
    }
    Ok(())
}

/// Values execute in microseconds, so rewriting data files would drop stored nanoseconds.
pub(crate) fn reject_nanosecond_fields(fields: &[IcebergField]) -> exn::Result<(), IoError> {
    if let Some(field) = fields.iter().find(|field| {
        field.any_field(|_, ty| {
            matches!(
                ty.as_primitive().and_then(StoredType::parse),
                Some(StoredType::TimestampNanos { .. })
            )
        })
    }) {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot rewrite data files of a table with nanosecond timestamp column '{}': \
             values are read in microseconds",
            field.name
        )));
    }
    Ok(())
}

pub trait IcebergFieldExt {
    fn any_field(&self, predicate: impl FnMut(i32, &IcebergType) -> bool) -> bool;
    fn temporal_type(&self) -> Option<IcebergTemporalType>;
    fn scalar_default(&self, value: &Value) -> exn::Result<ScalarValue, IoError>;
}

impl IcebergFieldExt for IcebergField {
    fn any_field(&self, mut predicate: impl FnMut(i32, &IcebergType) -> bool) -> bool {
        fn visit(
            id: i32,
            ty: &IcebergType,
            predicate: &mut impl FnMut(i32, &IcebergType) -> bool,
        ) -> bool {
            predicate(id, ty)
                || match ty {
                    IcebergType::Primitive(_) => false,
                    IcebergType::Struct { fields } => {
                        fields.iter().any(|f| visit(f.id, &f.ty, predicate))
                    }
                    IcebergType::List {
                        element_id,
                        element,
                        ..
                    } => visit(*element_id, element, predicate),
                    IcebergType::Map {
                        key_id,
                        key,
                        value_id,
                        value,
                        ..
                    } => visit(*key_id, key, predicate) || visit(*value_id, value, predicate),
                }
        }
        visit(self.id, &self.ty, &mut predicate)
    }
    fn temporal_type(&self) -> Option<IcebergTemporalType> {
        IcebergTemporalType::parse(self.ty.as_primitive()?)
    }
    fn scalar_default(&self, value: &Value) -> exn::Result<ScalarValue, IoError> {
        parse_iceberg_typed_default(&self.ty, value)
    }
}

pub(crate) trait PartitionFieldExt {
    fn resolve_field<'a>(
        &self,
        sources: &'a [IcebergField],
    ) -> Option<(&'a IcebergField, PartitionTransform, DataType)>;
}

impl PartitionFieldExt for PartitionField {
    fn resolve_field<'a>(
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
        let result = transform.result_type(&typed_to_ir(&source.ty).ok()?).ok()?;
        Some((source, transform, result))
    }
}

pub(crate) trait PartitionSpecExt {
    fn write_fields(&self, sources: &[IcebergField]) -> Option<Vec<PartitionConfig>>;
    fn validate_for_write(&self, schema: &IcebergSchema) -> exn::Result<(), IoError>;
}

impl PartitionSpecExt for PartitionSpec {
    /// An empty spec is writable. A spec with even one unknown field is read-only.
    fn write_fields(&self, sources: &[IcebergField]) -> Option<Vec<PartitionConfig>> {
        self.fields
            .iter()
            .map(|field| {
                let (source, transform, _) = field.resolve_field(sources)?;
                Some(PartitionConfig {
                    source_col: source.name.clone(),
                    partition_field_name: field.name.clone(),
                    transform,
                })
            })
            .collect()
    }

    fn validate_for_write(&self, schema: &IcebergSchema) -> exn::Result<(), IoError> {
        if let Some(field) = self
            .fields
            .iter()
            .find(|field| field.resolve_field(&schema.fields).is_none())
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot write unsupported Iceberg partition spec {} (field '{}', transform '{}')",
                self.spec_id, field.name, field.transform
            )));
        }
        Ok(())
    }
}

pub(crate) fn snapshot_counter(value: i64) -> exn::Result<u64, IoError> {
    u64::try_from(value)
        .map_err(|_| IoError::data_corruption("Negative Iceberg snapshot counter").into())
}

/// Mutable commit state. Retain unknown properties and schema history through edits,
/// including v1 tables with no UUID, which cannot be bound as catalog write targets.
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

pub(crate) fn read_write_options(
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
pub(crate) fn validate_iceberg_write_options(
    options: &SinkOptions,
    schema: &goose_ir::Schema,
    fallback_format: Option<IcebergDataFormat>,
) -> exn::Result<(), IoError> {
    options
        .validate_expected_version()
        .map_err(|e| IoError::invalid_sql(e.to_string()))?;
    options
        .validate_commit_properties()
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
    pub(crate) fn apply_requested_data_format(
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

    pub(crate) fn set_write_options(&mut self, options: &SinkOptions) {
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

    pub(crate) fn parse_and_validate(raw: &str, label: &str) -> exn::Result<Self, IoError> {
        // A plain Value would silently keep the last of two current snapshot IDs.
        struct TableObject;
        impl<'de> serde::de::Visitor<'de> for TableObject {
            type Value = Value;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an Iceberg metadata object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Value, A::Error> {
                let mut fields = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if fields.contains_key(&key) {
                        return Err(serde::de::Error::custom(format!("duplicate field `{key}`")));
                    }
                    fields.insert(key, map.next_value()?);
                }
                Ok(Value::Object(fields))
            }
        }
        let mut decoder = serde_json::Deserializer::from_str(raw);
        let json = serde::Deserializer::deserialize_map(&mut decoder, TableObject)
            .and_then(|json| decoder.end().map(|()| json))
            .map_err(|e| {
                IoError::data_corruption(format!(
                    "Failed to parse Iceberg TableMetadata {}: {e}",
                    crate::redact_uri(label)
                ))
            })?;
        Self::from_json(json, label)
    }

    pub(crate) fn from_json(mut json: Value, label: &str) -> exn::Result<Self, IoError> {
        let label = crate::redact_uri(label);
        let invalid = |e: &dyn std::fmt::Display| {
            IoError::data_corruption(format!(
                "Failed to parse Iceberg TableMetadata {label}: {e}"
            ))
        };

        if let Some(fields) = json
            .get_mut("schema")
            .and_then(|schema| schema.get_mut("fields"))
            .and_then(Value::as_array_mut)
        {
            normalize_iceberg_fields_json(fields);
        }
        if let Some(schemas) = json.get_mut("schemas").and_then(Value::as_array_mut) {
            for schema in schemas {
                if let Some(fields) = schema.get_mut("fields").and_then(Value::as_array_mut) {
                    normalize_iceberg_fields_json(fields);
                }
            }
        }

        // Normalize the legacy schema and partition layout without upgrading the table,
        // synthesizing a write identity, or renumbering v1 snapshots.
        if json["format-version"] == 1 {
            let uuid = json
                .get("table-uuid")
                .cloned()
                .unwrap_or_else(|| Value::String(String::new()));
            let snapshots = json.get_mut("snapshots").map(Value::take);
            json = goose_iceberg_spec::normalize_v1_metadata_json(json).map_err(|e| invalid(&e))?;
            json["format-version"] = 1.into();
            json["table-uuid"] = uuid;
            if let Some(snapshots) = snapshots {
                json["snapshots"] = snapshots;
            }
        }
        let has_default = json.get("default-spec-id").is_some();
        let has_specs = json.get("partition-specs").is_some();
        if let Some(snapshots) = json.get_mut("snapshots").and_then(Value::as_array_mut) {
            for snapshot in snapshots.iter_mut().filter_map(Value::as_object_mut) {
                snapshot.entry("sequence-number").or_insert(0.into());
                snapshot
                    .entry("summary")
                    .or_insert_with(|| serde_json::json!({}));
                for key in ["sequence-number", "first-row-id", "added-rows"] {
                    if snapshot
                        .get(key)
                        .is_some_and(|v| !v.is_null() && v.as_i64().is_none())
                    {
                        return Err(invalid(&format!("Invalid Iceberg snapshot {key}")).into());
                    }
                }
            }
        }
        let metadata: Self = serde_json::from_value(json).map_err(|e| invalid(&e))?;
        if !(1..=3).contains(&metadata.format_version) {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Iceberg format version {} in {label}",
                metadata.format_version
            ))));
        }
        if metadata.format_version >= 2 {
            if !has_default {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Iceberg v{} TableMetadata is missing required field 'default-spec-id' in {label}",
                    metadata.format_version
                ))));
            }
            if !has_specs {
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
        if let Some(id) = snapshot_id {
            if id < 0 {
                return Err(exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Iceberg snapshot ID {id}: must be non-negative"
                ))));
            }
            return self
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == id)
                .map(Some)
                .ok_or_else(|| {
                    exn::Exn::new(IoError::invalid_sql(format!(
                        "Snapshot id {id} not found in Iceberg metadata"
                    )))
                });
        }
        let Some(target_id) = self.current_snapshot_id.filter(|&id| id >= 0) else {
            return Ok(None);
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
            return self
                .snapshots
                .iter()
                .find(|s| s.snapshot_id == snap_id)
                .map(Some)
                .ok_or_else(|| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Snapshot id {snap_id} referenced by Iceberg {} '{ref_name}' not found in Iceberg metadata",
                        actual_kind.as_str()
                    )))
                });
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
        let parsed = goose_iceberg_spec::parse_name_mapping(raw).map_err(|e| {
            let msg = e.to_string();
            if msg.contains("Conflicting Iceberg name mapping") {
                IoError::cas_conflict(msg)
            } else {
                IoError::data_corruption(msg)
            }
        })?;
        Ok(Some(parsed.into_iter().collect()))
    }

    /// Converts this engine metadata view into a validated [`goose_iceberg_spec::TableMetadata`]
    /// so transaction, evolution, compaction, maintenance, and metadata-table state machines share
    /// one authoritative specification implementation.
    pub(crate) fn to_spec_metadata(
        &self,
    ) -> exn::Result<goose_iceberg_spec::TableMetadata, IoError> {
        let bytes = crate::iceberg::writer::serialize_iceberg_metadata_json(self, None)?;
        let mut raw: Value = serde_json::from_slice(&bytes).map_err(|e| {
            IoError::data_corruption(format!("Failed to serialize Iceberg TableMetadata: {e}"))
        })?;
        if self.format_version == 1 {
            raw = goose_iceberg_spec::normalize_v1_metadata_json(raw).map_err(map_spec_error)?;
        }
        goose_iceberg_spec::TableMetadata::validate(raw).map_err(|e| map_spec_error(e).into())
    }

    /// Builds a minimal validated [`goose_iceberg_spec::TableMetadata`] containing only the active
    /// schema and `sort-orders`, so compaction planning and physical health watermarks evaluate
    /// external tables without prematurely rejecting historical partition specs or snapshots.
    pub(crate) fn to_schema_sort_spec_metadata(
        &self,
    ) -> exn::Result<goose_iceberg_spec::TableMetadata, IoError> {
        let schema = self.current_schema()?;
        let mut schema_val = serde_json::to_value(schema)
            .map_err(|e| IoError::data_corruption(format!("Invalid Iceberg schema: {e}")))?;
        if let Some(obj) = schema_val.as_object_mut() {
            obj.insert("type".into(), serde_json::json!("struct"));
        }
        let sort_orders = self
            .extra
            .get("sort-orders")
            .cloned()
            .unwrap_or_else(|| serde_json::json!([{"order-id": 0, "fields": []}]));
        let default_sort_order_id = self
            .extra
            .get("default-sort-order-id")
            .cloned()
            .unwrap_or_else(|| serde_json::json!(0));
        let minimal = serde_json::json!({
            "format-version": 2,
            "table-uuid": if self.table_uuid.is_empty() { "00000000-0000-0000-0000-000000000000" } else { self.table_uuid.as_str() },
            "location": if self.location.is_empty() { "s3://placeholder/table" } else { self.location.as_str() },
            "last-sequence-number": 0,
            "last-updated-ms": self.last_updated_ms.max(0),
            "last-column-id": self.last_column_id.max(0),
            "current-schema-id": schema.schema_id,
            "schemas": [schema_val],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": default_sort_order_id,
            "sort-orders": sort_orders,
            "properties": {},
            "snapshots": [],
        });
        goose_iceberg_spec::TableMetadata::validate(minimal).map_err(|e| map_spec_error(e).into())
    }
}

/// Maps a structured [`goose_iceberg_spec::SpecError`] into an [`IoError`].
pub(crate) fn map_spec_error(err: goose_iceberg_spec::SpecError) -> IoError {
    use goose_iceberg_spec::SpecErrorKind;
    let msg = err.to_string();
    match err.kind() {
        SpecErrorKind::Conflict => IoError::cas_conflict(msg),
        SpecErrorKind::InvalidTransform
        | SpecErrorKind::InvalidLocation
        | SpecErrorKind::InvalidDelete => IoError::invalid_sql(msg),
        SpecErrorKind::InvalidMetadata
        | SpecErrorKind::InvalidManifest
        | SpecErrorKind::InvalidPuffin
        | SpecErrorKind::InvalidView
        | SpecErrorKind::InvalidSchema
        | SpecErrorKind::HistoryValidation => IoError::data_corruption(msg),
    }
}

/// Fills omitted `element-required` (`list`) and `value-required` (`map`) flags with `false`
/// before strongly typed `goose_iceberg_spec::IcebergType` deserialization.
pub(crate) fn normalize_iceberg_fields_json(fields: &mut [Value]) {
    let mut stack: Vec<&mut Value> = fields
        .iter_mut()
        .filter_map(|field| field.get_mut("type"))
        .collect();
    while let Some(ty) = stack.pop() {
        let Some(obj) = ty.as_object_mut() else {
            continue;
        };
        match obj.get("type").and_then(Value::as_str) {
            Some("struct") => {
                if let Some(children) = obj.get_mut("fields").and_then(Value::as_array_mut) {
                    stack.extend(
                        children
                            .iter_mut()
                            .filter_map(|field| field.get_mut("type")),
                    );
                }
            }
            Some("list") => {
                obj.entry("element-required").or_insert(Value::Bool(false));
                if let Some(element) = obj.get_mut("element") {
                    stack.push(element);
                }
            }
            Some("map") => {
                obj.entry("value-required").or_insert(Value::Bool(false));
                let mut key_slot = None;
                let mut val_slot = None;
                for (k, v) in obj.iter_mut() {
                    if k == "key" {
                        key_slot = Some(v);
                    } else if k == "value" {
                        val_slot = Some(v);
                    }
                }
                if let Some(k) = key_slot {
                    stack.push(k);
                }
                if let Some(v) = val_slot {
                    stack.push(v);
                }
            }
            _ => {}
        }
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
pub use paths::path_to_file_uri_for_host;
pub(crate) use paths::resolve_checked_iceberg_location;
pub use paths::resolve_iceberg_location;
pub use paths::resolve_iceberg_path;
pub use paths::resolve_iceberg_path_with_location;
pub use types::iceberg_schema_to_ir;
pub use types::iceberg_type_to_ir;
pub use types::ir_type_to_iceberg;
pub use types::parse_iceberg_default_value;
use types::parse_iceberg_typed_default;
pub(crate) use types::typed_to_ir;
