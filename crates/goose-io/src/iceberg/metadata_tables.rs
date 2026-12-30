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

//! Read-only Apache Iceberg metadata relations (`snapshots`, `history`, `files`, `manifests`,
//! `partitions`) exposed for named Iceberg tables.

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::CustomMorsel;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::IoError;
use crate::ObjectStore;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::parse_manifest_list_bytes;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::reader::IcebergTableSource;

/// The five standard read-only Apache Iceberg metadata relations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IcebergMetadataTable {
    Snapshots,
    History,
    Files,
    Manifests,
    Partitions,
}

impl IcebergMetadataTable {
    pub const ALL: &'static [Self] = &[
        Self::Snapshots,
        Self::History,
        Self::Files,
        Self::Manifests,
        Self::Partitions,
    ];

    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "snapshots" => Some(Self::Snapshots),
            "history" => Some(Self::History),
            "files" => Some(Self::Files),
            "manifests" => Some(Self::Manifests),
            "partitions" => Some(Self::Partitions),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Snapshots => "snapshots",
            Self::History => "history",
            Self::Files => "files",
            Self::Manifests => "manifests",
            Self::Partitions => "partitions",
        }
    }

    pub fn schema(self) -> Schema {
        match self {
            Self::Snapshots => Schema::new(vec![
                Field::new("committed_at", DataType::TimestampMicros, false),
                Field::new("snapshot_id", DataType::Int64, false),
                Field::new("parent_id", DataType::Int64, true),
                Field::new("operation", DataType::Utf8, true),
                Field::new("manifest_list", DataType::Utf8, false),
                Field::new("summary", DataType::Variant, false),
            ]),
            Self::History => Schema::new(vec![
                Field::new("made_current_at", DataType::TimestampMicros, false),
                Field::new("snapshot_id", DataType::Int64, false),
                Field::new("parent_id", DataType::Int64, true),
                Field::new("is_current_ancestor", DataType::Boolean, false),
            ]),
            Self::Files => Schema::new(vec![
                Field::new("content", DataType::Int32, false),
                Field::new("file_path", DataType::Utf8, false),
                Field::new("file_format", DataType::Utf8, false),
                Field::new("spec_id", DataType::Int32, false),
                Field::new("partition", DataType::Variant, false),
                Field::new("record_count", DataType::Int64, false),
                Field::new("file_size_in_bytes", DataType::Int64, false),
                Field::new("column_sizes", DataType::Variant, false),
                Field::new("value_counts", DataType::Variant, false),
                Field::new("null_value_counts", DataType::Variant, false),
                Field::new("nan_value_counts", DataType::Variant, false),
                Field::new("lower_bounds", DataType::Variant, false),
                Field::new("upper_bounds", DataType::Variant, false),
                Field::new("split_offsets", DataType::Variant, false),
                Field::new("equality_ids", DataType::Variant, false),
                Field::new("referenced_data_file", DataType::Utf8, true),
            ]),
            Self::Manifests => Schema::new(vec![
                Field::new("content", DataType::Int32, false),
                Field::new("path", DataType::Utf8, false),
                Field::new("length", DataType::Int64, false),
                Field::new("partition_spec_id", DataType::Int32, false),
                Field::new("added_snapshot_id", DataType::Int64, false),
                Field::new("added_data_files_count", DataType::Int32, false),
                Field::new("existing_data_files_count", DataType::Int32, false),
                Field::new("deleted_data_files_count", DataType::Int32, false),
                Field::new("added_rows_count", DataType::Int64, true),
                Field::new("existing_rows_count", DataType::Int64, true),
                Field::new("deleted_rows_count", DataType::Int64, false),
                Field::new("partition_summaries", DataType::Variant, false),
            ]),
            Self::Partitions => Schema::new(vec![
                Field::new("partition", DataType::Variant, false),
                Field::new("spec_id", DataType::Int32, false),
                Field::new("record_count", DataType::Int64, false),
                Field::new("file_count", DataType::Int32, false),
                Field::new("total_data_file_size_in_bytes", DataType::Int64, false),
                Field::new("position_delete_record_count", DataType::Int64, false),
                Field::new("position_delete_file_count", DataType::Int32, false),
                Field::new("equality_delete_record_count", DataType::Int64, false),
                Field::new("equality_delete_file_count", DataType::Int32, false),
                Field::new("last_updated_at", DataType::TimestampMicros, true),
                Field::new("last_updated_snapshot_id", DataType::Int64, true),
            ]),
        }
    }
}

fn ms_to_micros(ms: i64) -> i64 {
    ms.saturating_mul(1_000)
}

fn json_variant(value: &serde_json::Value) -> exn::Result<ScalarValue, IoError> {
    let raw = serde_json::to_string(value)
        .map_err(|e| IoError::internal(format!("Failed to serialize metadata JSON: {e}")))?;
    let variant = goose_ir::variant::parse_json(&raw)
        .map_err(|e| IoError::internal(format!("Failed to encode metadata variant: {e}")))?;
    Ok(ScalarValue::Variant(variant))
}

fn scalar_to_json(val: &Option<ScalarValue>) -> serde_json::Value {
    match val {
        None | Some(ScalarValue::Null(_)) => serde_json::Value::Null,
        Some(ScalarValue::Boolean(b)) => serde_json::Value::Bool(*b),
        Some(ScalarValue::Int8(v)) => serde_json::json!(*v),
        Some(ScalarValue::Int16(v)) => serde_json::json!(*v),
        Some(ScalarValue::Int32(v)) => serde_json::json!(*v),
        Some(ScalarValue::Int64(v)) => serde_json::json!(*v),
        Some(ScalarValue::UInt8(v)) => serde_json::json!(*v),
        Some(ScalarValue::UInt16(v)) => serde_json::json!(*v),
        Some(ScalarValue::UInt32(v)) => serde_json::json!(*v),
        Some(ScalarValue::UInt64(v)) => serde_json::json!(*v),
        Some(ScalarValue::Float32(v)) if v.is_finite() => serde_json::json!(*v),
        Some(ScalarValue::Float64(v)) if v.is_finite() => serde_json::json!(*v),
        Some(ScalarValue::Utf8(s)) => serde_json::Value::String(s.clone()),
        Some(other) => serde_json::Value::String(other.to_string()),
    }
}

fn partition_to_json(partition: &HashMap<String, Option<ScalarValue>>) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let ordered: BTreeMap<&str, &Option<ScalarValue>> =
        partition.iter().map(|(k, v)| (k.as_str(), v)).collect();
    for (k, v) in ordered {
        map.insert(k.to_owned(), scalar_to_json(v));
    }
    serde_json::Value::Object(map)
}

fn i32_i64_map_to_json(values: &HashMap<i32, i64>) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let ordered: BTreeMap<i32, i64> = values.iter().map(|(&k, &v)| (k, v)).collect();
    for (k, v) in ordered {
        map.insert(k.to_string(), serde_json::json!(v));
    }
    serde_json::Value::Object(map)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2 + 2);
    out.push_str("0x");
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn bounds_map_to_json(
    bounds: &HashMap<i32, Vec<u8>>,
    field_types: &HashMap<i32, (IcebergField, DataType)>,
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let ordered: BTreeMap<i32, &Vec<u8>> = bounds.iter().map(|(&k, v)| (k, v)).collect();
    for (fid, bytes) in ordered {
        let rendered = field_types
            .get(&fid)
            .and_then(|(field, dt)| field.decode_bound(bytes, dt))
            .map_or_else(|| hex_encode(bytes), |v| v.to_string());
        map.insert(fid.to_string(), serde_json::Value::String(rendered));
    }
    serde_json::Value::Object(map)
}

fn build_batch(schema: &Schema, rows: Vec<Vec<ScalarValue>>) -> exn::Result<RowVector, IoError> {
    let mut columns = Vec::with_capacity(schema.len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let vals: Vec<ScalarValue> = rows.iter().map(|r| r[col_idx].clone()).collect();
        let vec = Vector::from_scalars(&field.data_type, &vals).map_err(IoError::from_vector)?;
        columns.push(vec);
    }
    RowVector::new(Arc::new(schema.clone()), columns).map_err(IoError::from_vector)
}

fn field_types_for_metadata(
    metadata: &IcebergTableMetadata,
) -> HashMap<i32, (IcebergField, DataType)> {
    let mut out = HashMap::new();
    if let Ok(ice_schema) = metadata.current_schema()
        && let Ok((ir_schema, id_to_col)) = iceberg_schema_to_ir(ice_schema)
    {
        for (fid, idx) in id_to_col {
            if let Some(field) = ir_schema.fields().get(idx) {
                let source = ice_schema.fields[idx].clone();
                out.insert(fid, (source, field.data_type.clone()));
            }
        }
    }
    out
}

impl IcebergTableSource {
    /// Opens one of the five read-only Apache Iceberg metadata relations
    /// (`snapshots`, `history`, `files`, `manifests`, `partitions`) directly from a table
    /// directory or `*.metadata.json` location.
    ///
    /// Loads only `*.metadata.json` once without opening a base table or reading any manifest
    /// list `.avro` file for `snapshots`, `history`, `manifests`, or `partitions`.
    pub fn open_metadata_table_location(
        canonical_name: &str,
        location: &str,
        kind: IcebergMetadataTable,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let host = crate::object_store::ambient_host();
        Self::open_metadata_table_location_for_host(
            &host,
            canonical_name,
            location,
            kind,
            credentials,
        )
    }

    /// Opens one of the five read-only Apache Iceberg metadata relations resolved against `host`.
    pub fn open_metadata_table_location_for_host(
        host: &goose_ir::GlobalContext,
        canonical_name: &str,
        location: &str,
        kind: IcebergMetadataTable,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let loaded =
            crate::iceberg::reader::open::load_table_metadata_at_location(location, &credentials)?;
        let table_dir = if loaded.table_dir.as_os_str().is_empty() {
            loaded.table_dir
        } else {
            host.absolute_path(&loaded.table_dir)
                .map_err(|e| crate::local_access_error(&loaded.table_dir, e))?
        };
        open_metadata_table_from_loaded(
            canonical_name,
            kind,
            table_dir,
            loaded.metadata,
            loaded.store,
            credentials.location_policy().clone(),
        )
    }

    /// Opens one of the five read-only Apache Iceberg metadata relations
    /// (`snapshots`, `history`, `files`, `manifests`, `partitions`) for this table.
    ///
    /// `files`, `manifests` and `partitions` stream from the manifests under
    /// [`goose_vector::ScanByteBudget`] and enforce this table's [`crate::LocationPolicy`] on
    /// every manifest path, so `LIMIT` queries do not materialize the whole table. Opening
    /// `manifests` or `partitions` reads neither the manifest list nor a manifest.
    pub fn open_metadata_table(
        &self,
        canonical_name: &str,
        kind: IcebergMetadataTable,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let metadata = self.load_current_metadata()?;
        open_metadata_table_from_loaded(
            canonical_name,
            kind,
            self.table_dir().to_path_buf(),
            metadata,
            self.object_store().cloned(),
            self.storage_credentials_policy().clone(),
        )
    }

    fn load_current_metadata(&self) -> exn::Result<IcebergTableMetadata, IoError> {
        let location = self
            .metadata_location()
            .ok_or_else(|| IoError::invalid_sql("Iceberg metadata unavailable on this source"))?;
        self.storage_credentials_policy()
            .check_concrete_read_path(location)?;
        if let Some(store) = self.object_store() {
            IcebergTableMetadata::load_from_store(store, location)
        } else {
            IcebergTableMetadata::load_from_file(Path::new(location))
        }
    }
}

fn manifest_list_path_for(
    metadata: &IcebergTableMetadata,
    table_dir: &Path,
    policy: &crate::LocationPolicy,
) -> exn::Result<Option<String>, IoError> {
    metadata
        .resolve_snapshot(None)?
        .map(|snapshot| {
            resolve_checked_iceberg_location(
                table_dir,
                Some(&metadata.location),
                &snapshot.manifest_list,
                policy,
            )
        })
        .transpose()
}

fn open_metadata_table_from_loaded(
    canonical_name: &str,
    kind: IcebergMetadataTable,
    table_dir: PathBuf,
    metadata: IcebergTableMetadata,
    store: Option<Arc<dyn ObjectStore>>,
    policy: crate::LocationPolicy,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let schema = kind.schema();
    if kind == IcebergMetadataTable::Files {
        let manifest_list = match manifest_list_path_for(&metadata, &table_dir, &policy)? {
            Some(path) => read_manifest_list_at(store.as_ref(), &path)?,
            None => Vec::new(),
        };
        let field_types = field_types_for_metadata(&metadata);
        return Ok(Arc::new(IcebergFilesTableSource {
            name: canonical_name.to_owned(),
            schema,
            table_dir,
            table_location: metadata.location,
            store,
            policy,
            manifest_list: Arc::new(manifest_list),
            all_schemas: Arc::new(metadata.schemas),
            field_types: Arc::new(field_types),
        }));
    }
    let rows = match kind {
        IcebergMetadataTable::Snapshots => build_snapshots_rows(&metadata)?,
        IcebergMetadataTable::History => build_history_rows(&metadata),
        IcebergMetadataTable::Files => unreachable!("handled above"),
        IcebergMetadataTable::Manifests => {
            let manifests = LazyManifests {
                manifest_list_path: manifest_list_path_for(&metadata, &table_dir, &policy)?,
                table_dir,
                table_location: metadata.location,
                store,
                policy,
            };
            return Ok(Arc::new(IcebergManifestsTableSource {
                name: canonical_name.to_owned(),
                schema,
                manifests,
            }));
        }
        IcebergMetadataTable::Partitions => {
            let manifests = LazyManifests {
                manifest_list_path: manifest_list_path_for(&metadata, &table_dir, &policy)?,
                table_dir,
                table_location: metadata.location,
                store,
                policy,
            };
            let snap_ts_by_id = metadata
                .snapshots
                .iter()
                .map(|s| (s.snapshot_id, s.timestamp_ms))
                .collect();
            return Ok(Arc::new(IcebergPartitionsTableSource {
                name: canonical_name.to_owned(),
                schema,
                manifests,
                snap_ts_by_id,
                all_schemas: metadata.schemas,
            }));
        }
    };
    let batches = if rows.is_empty() {
        Vec::new()
    } else {
        vec![build_batch(&schema, rows)?]
    };
    Ok(Arc::new(MemoryTableSource::new(
        canonical_name,
        schema,
        batches,
    )))
}

fn build_snapshots_rows(
    metadata: &IcebergTableMetadata,
) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
    let mut snaps: Vec<_> = metadata.snapshots.iter().collect();
    snaps.sort_by_key(|s| (s.timestamp_ms, s.sequence_number, s.snapshot_id));
    let mut rows = Vec::with_capacity(snaps.len());
    for snap in snaps {
        let mut summary_map = serde_json::Map::new();
        let ordered: BTreeMap<&str, &str> = snap
            .summary
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        for (k, v) in ordered {
            summary_map.insert(k.to_owned(), serde_json::Value::String(v.to_owned()));
        }
        rows.push(vec![
            ScalarValue::TimestampMicros(ms_to_micros(snap.timestamp_ms)),
            ScalarValue::Int64(snap.snapshot_id),
            snap.parent_snapshot_id
                .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
            snap.summary
                .get("operation")
                .cloned()
                .map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
            ScalarValue::Utf8(snap.manifest_list.clone()),
            json_variant(&serde_json::Value::Object(summary_map))?,
        ]);
    }
    Ok(rows)
}

fn build_history_rows(metadata: &IcebergTableMetadata) -> Vec<Vec<ScalarValue>> {
    let by_id: HashMap<i64, Option<i64>> = metadata
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id, s.parent_snapshot_id))
        .collect();

    let mut current_ancestors = HashSet::new();
    let mut next = metadata.current_snapshot_id.filter(|&id| id >= 0);
    while let Some(id) = next {
        if !current_ancestors.insert(id) {
            break;
        }
        next = by_id
            .get(&id)
            .copied()
            .flatten()
            .filter(|&parent| parent >= 0);
    }

    let entries: Vec<(i64, i64)> = if let Some(log) = metadata
        .extra
        .get("snapshot-log")
        .and_then(serde_json::Value::as_array)
        && !log.is_empty()
    {
        log.iter()
            .filter_map(|entry| {
                let ts = entry.get("timestamp-ms")?.as_i64()?;
                let sid = entry.get("snapshot-id")?.as_i64()?;
                Some((ts, sid))
            })
            .collect()
    } else {
        let mut snaps: Vec<_> = metadata.snapshots.iter().collect();
        snaps.sort_by_key(|s| (s.timestamp_ms, s.sequence_number, s.snapshot_id));
        snaps
            .into_iter()
            .map(|s| (s.timestamp_ms, s.snapshot_id))
            .collect()
    };

    entries
        .into_iter()
        .map(|(ts_ms, sid)| {
            let parent = by_id
                .get(&sid)
                .copied()
                .flatten()
                .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64);
            vec![
                ScalarValue::TimestampMicros(ms_to_micros(ts_ms)),
                ScalarValue::Int64(sid),
                parent,
                ScalarValue::Boolean(current_ancestors.contains(&sid)),
            ]
        })
        .collect()
}

/// Streaming per-manifest [`TableSource`] for the Iceberg `$files` metadata relation.
///
/// Opens and decodes one manifest Avro file per morsel on demand, materializing only projected
/// columns in bounded row batches charged against [`goose_vector::ScanByteBudget`] so queries like
/// `SELECT file_path FROM "tbl$files" LIMIT 1` stop early without reading all manifests.
struct IcebergFilesTableSource {
    name: String,
    schema: Schema,
    table_dir: PathBuf,
    table_location: String,
    store: Option<Arc<dyn ObjectStore>>,
    policy: crate::LocationPolicy,
    manifest_list: Arc<Vec<ManifestListEntry>>,
    all_schemas: Arc<Vec<IcebergSchema>>,
    field_types: Arc<HashMap<i32, (IcebergField, DataType)>>,
}

#[derive(Debug)]
struct IcebergFilesMorsel {
    manifest_idx: usize,
    projection: Option<Vec<usize>>,
    estimated_rows: usize,
}

impl CustomMorsel for IcebergFilesMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        self.estimated_rows
    }
}

fn check_metadata_scan_active() -> exn::Result<(), IoError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || goose_vector::ScanByteBudget::current()
            .read_cancellation()
            .is_some_and(|c| c.load(std::sync::atomic::Ordering::Acquire))
    {
        exn::bail!(IoError::new(
            goose_ir::ErrorCode::Cancelled,
            "Metadata scan cancelled"
        ));
    }
    Ok(())
}

fn files_col_value(
    col_idx: usize,
    entry: &ManifestEntry,
    partition_spec_id: i32,
    field_types: &HashMap<i32, (IcebergField, DataType)>,
) -> exn::Result<ScalarValue, IoError> {
    let df = &entry.data_file;
    Ok(match col_idx {
        0 => ScalarValue::Int32(df.content),
        1 => ScalarValue::Utf8(df.file_path.clone()),
        2 => ScalarValue::Utf8(df.file_format.clone()),
        3 => ScalarValue::Int32(partition_spec_id),
        4 => json_variant(&partition_to_json(&df.partition))?,
        5 => ScalarValue::Int64(df.record_count),
        6 => ScalarValue::Int64(df.file_size_in_bytes),
        7 => json_variant(&i32_i64_map_to_json(&df.column_sizes))?,
        8 => json_variant(&i32_i64_map_to_json(&df.value_counts))?,
        9 => json_variant(&i32_i64_map_to_json(&df.null_value_counts))?,
        10 => json_variant(&i32_i64_map_to_json(&df.nan_value_counts))?,
        11 => json_variant(&bounds_map_to_json(&df.lower_bounds, field_types))?,
        12 => json_variant(&bounds_map_to_json(&df.upper_bounds, field_types))?,
        13 => json_variant(&serde_json::json!(df.split_offsets))?,
        14 => json_variant(&serde_json::json!(df.equality_ids))?,
        15 => df
            .referenced_data_file
            .clone()
            .map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
        other => exn::bail!(IoError::internal(format!(
            "Invalid $files column index {other}"
        ))),
    })
}

fn build_projected_batch<R>(
    full_schema: &Schema,
    projection: Option<&[usize]>,
    rows: &[R],
    value: impl Fn(usize, &R) -> exn::Result<ScalarValue, IoError>,
) -> exn::Result<RowVector, IoError> {
    let col_indices: Vec<usize> = match projection {
        Some(idxs) => idxs.to_vec(),
        None => (0..full_schema.len()).collect(),
    };
    let proj_schema = Arc::new(full_schema.project(&col_indices).map_err(IoError::from)?);
    let mut columns = Vec::with_capacity(col_indices.len());
    for &col_idx in &col_indices {
        let dt = &full_schema.field(col_idx).data_type;
        let mut vals = Vec::with_capacity(rows.len());
        for row in rows {
            vals.push(value(col_idx, row)?);
        }
        columns.push(Vector::from_scalars(dt, &vals).map_err(IoError::from_vector)?);
    }
    RowVector::new_with_rows(proj_schema, columns, rows.len()).map_err(IoError::from_vector)
}

/// Emits rows from `iter` in bounded chunks without materializing the full stream, stopping early
/// when `on_batch` declines and checking cancellation/deadlines even for empty results.
fn stream_projected_iter<R>(
    schema: &Schema,
    projection: Option<&[usize]>,
    iter: impl IntoIterator<Item = R>,
    batch_size: usize,
    value: impl Fn(usize, &R) -> exn::Result<ScalarValue, IoError>,
    on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<bool, IoError> {
    let chunk_cap = batch_size.clamp(1, 2048);
    let mut chunk = Vec::with_capacity(chunk_cap.min(256));
    for item in iter {
        chunk.push(item);
        if chunk.len() == chunk_cap {
            check_metadata_scan_active()?;
            let batch = build_projected_batch(schema, projection, &chunk, &value)?;
            goose_vector::ScanByteBudget::current().charge(batch.decoded_bytes())?;
            chunk.clear();
            if !on_batch(batch)? {
                return Ok(false);
            }
        }
    }
    check_metadata_scan_active()?;
    if !chunk.is_empty() {
        let batch = build_projected_batch(schema, projection, &chunk, &value)?;
        goose_vector::ScanByteBudget::current().charge(batch.decoded_bytes())?;
        if !on_batch(batch)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn resolve_metadata_object_len(
    store: Option<&Arc<dyn ObjectStore>>,
    key: &str,
) -> exn::Result<usize, IoError> {
    let len = if let Some(store) = store {
        crate::object_store::admitted_file_len(store, key)?
    } else {
        std::fs::metadata(key)
            .map_err(|e| crate::local_access_error(Path::new(key), e))?
            .len()
    };
    usize::try_from(len)
        .map_err(|_| IoError::overflow("Iceberg metadata object exceeds address space").into())
}

fn read_bounded_manifest_list(
    store: Option<&Arc<dyn ObjectStore>>,
    key: &str,
    size: usize,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    match store {
        Some(store) => {
            let bytes = crate::object_store::admitted_range(store, key, 0, size)?;
            if bytes.len() != size {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest list {} is {} bytes, expected {size}",
                    crate::redact_uri(key),
                    bytes.len()
                )));
            }
            parse_manifest_list_bytes(bytes.as_ref(), key)
        }
        None => {
            let invalid = |e| IoError::data_corruption(format!("Iceberg manifest list {key}: {e}"));
            let file = crate::local_io::AdmittedFile::open(key).map_err(invalid)?;
            if file.metadata().map_err(invalid)?.len() != size as u64 {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest list size mismatch: {key}"
                )));
            }
            let mut bytes = Vec::with_capacity(size);
            file.take(size as u64)
                .read_to_end(&mut bytes)
                .map_err(invalid)?;
            parse_manifest_list_bytes(&bytes, key)
        }
    }
}

fn manifest_list_entry_bytes(entry: &ManifestListEntry) -> usize {
    let summary_bytes: usize = entry
        .partitions
        .iter()
        .flatten()
        .map(|summary| {
            std::mem::size_of_val(summary)
                + summary.lower_bound.as_ref().map_or(0, Vec::len)
                + summary.upper_bound.as_ref().map_or(0, Vec::len)
        })
        .sum();
    std::mem::size_of::<ManifestListEntry>() + entry.manifest_path.len() + summary_bytes
}

fn read_checked_manifest(
    store: Option<&Arc<dyn ObjectStore>>,
    table_dir: &Path,
    table_location: &str,
    policy: &crate::LocationPolicy,
    manifest: &ManifestListEntry,
    schemas: &[IcebergSchema],
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    check_metadata_scan_active()?;
    let key = resolve_checked_iceberg_location(
        table_dir,
        Some(table_location),
        &manifest.manifest_path,
        policy,
    )?;
    if manifest.manifest_length < 0 {
        exn::bail!(IoError::data_corruption(format!(
            "Iceberg manifest {} has invalid negative length {}",
            crate::redact_uri(&key),
            manifest.manifest_length
        )));
    }
    let byte_len = if manifest.manifest_length > 0 {
        usize::try_from(manifest.manifest_length)
            .map_err(|_| IoError::overflow("Iceberg manifest length exceeds address space"))?
    } else {
        resolve_metadata_object_len(store, &key)?
    };
    // Charge the manifest's actual byte length BEFORE downloading and decoding it so empty
    // projections (`SELECT COUNT(*)`) and zero-length v1 manifest entries cannot bypass
    // `ScanByteBudget`.
    goose_vector::ScanByteBudget::current().charge(byte_len.max(1))?;
    read_snapshot_manifest_at_with_schemas(store, &key, manifest, Some(byte_len), schemas)
}

impl TableSource for IcebergFilesTableSource {
    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        let total: u64 = self
            .manifest_list
            .iter()
            .filter_map(|m| u64::try_from(m.manifest_length).ok())
            .sum();
        Some(total)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        if self.manifest_list.is_empty() {
            return Some(goose_ir::stats::Estimate::Exact {
                value: 0,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            });
        }
        let total = self.manifest_list.iter().try_fold(0_u64, |acc, m| {
            let added = u64::try_from(m.added_files_count?).ok()?;
            let existing = u64::try_from(m.existing_files_count?).ok()?;
            let deleted = u64::try_from(m.deleted_files_count?).ok()?;
            if added == 0 && existing == 0 && deleted == 0 {
                return None;
            }
            acc.checked_add(added)?.checked_add(existing)
        })?;
        Some(goose_ir::stats::Estimate::Exact {
            value: total,
            source: goose_ir::stats::Provenance::IcebergManifestList,
        })
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value)
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut morsels = Vec::with_capacity(self.manifest_list.len());
        let mut bytes_scanned = 0_u64;
        for (manifest_idx, manifest) in self.manifest_list.iter().enumerate() {
            let live_files = manifest
                .added_files_count
                .unwrap_or(-1)
                .max(0)
                .saturating_add(manifest.existing_files_count.unwrap_or(-1).max(0))
                as usize;
            if manifest.added_files_count == Some(0)
                && manifest.existing_files_count == Some(0)
                && manifest.deleted_files_count.is_some_and(|n| n > 0)
            {
                continue;
            }
            bytes_scanned =
                bytes_scanned.saturating_add(u64::try_from(manifest.manifest_length).unwrap_or(0));
            morsels.push(IoMorsel::Custom(Arc::new(IcebergFilesMorsel {
                manifest_idx,
                projection: req.projection.map(<[usize]>::to_vec),
                estimated_rows: live_files,
            })));
        }
        let stats = ScanPlanStats {
            total_files: self.manifest_list.len(),
            total_row_groups: morsels.len(),
            bytes_scanned,
            ..Default::default()
        };
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let mut out = Vec::new();
        self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
            out.push(batch);
            Ok(true)
        })?;
        Ok(out)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        _max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let Some(fm) = morsel.downcast_custom::<IcebergFilesMorsel>() else {
            exn::bail!(IoError::internal(
                "IcebergFilesTableSource received unexpected morsel"
            ));
        };
        let manifest = &self.manifest_list[fm.manifest_idx];
        let entries = read_checked_manifest(
            self.store.as_ref(),
            &self.table_dir,
            &self.table_location,
            &self.policy,
            manifest,
            &self.all_schemas,
        )?;
        stream_projected_iter(
            &self.schema,
            fm.projection.as_deref(),
            entries.iter().filter(|e| e.status != 2),
            batch_size,
            |col_idx, entry| {
                files_col_value(
                    col_idx,
                    entry,
                    manifest.partition_spec_id,
                    &self.field_types,
                )
            },
            on_batch,
        )
        .map(drop)
    }
}

/// The manifests of the current snapshot. Nothing is read before a scan asks for it.
struct LazyManifests {
    manifest_list_path: Option<String>,
    table_dir: PathBuf,
    table_location: String,
    store: Option<Arc<dyn ObjectStore>>,
    policy: crate::LocationPolicy,
}

impl LazyManifests {
    fn read_list(&self) -> exn::Result<Vec<ManifestListEntry>, IoError> {
        check_metadata_scan_active()?;
        let Some(path) = &self.manifest_list_path else {
            return Ok(Vec::new());
        };
        let byte_len = resolve_metadata_object_len(self.store.as_ref(), path)?;
        let budget = goose_vector::ScanByteBudget::current();
        budget.charge(byte_len.max(1))?;
        let list = read_bounded_manifest_list(self.store.as_ref(), path, byte_len)?;
        let decoded_bytes: usize = list.iter().map(manifest_list_entry_bytes).sum();
        budget.charge(decoded_bytes)?;
        Ok(list)
    }

    fn read_manifest(
        &self,
        manifest: &ManifestListEntry,
        schemas: &[IcebergSchema],
    ) -> exn::Result<Vec<ManifestEntry>, IoError> {
        read_checked_manifest(
            self.store.as_ref(),
            &self.table_dir,
            &self.table_location,
            &self.policy,
            manifest,
            schemas,
        )
    }

    fn row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.manifest_list_path
            .is_none()
            .then_some(goose_ir::stats::Estimate::Exact {
                value: 0,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            })
    }

    /// One morsel covers the whole relation.
    fn plan(&self, projection: Option<&[usize]>) -> (Vec<IoMorsel>, ScanPlanStats) {
        let morsels: Vec<IoMorsel> = self
            .manifest_list_path
            .iter()
            .map(|_| {
                IoMorsel::Custom(Arc::new(LazyManifestsMorsel {
                    projection: projection.map(<[usize]>::to_vec),
                }))
            })
            .collect();
        let stats = ScanPlanStats {
            total_files: morsels.len(),
            total_row_groups: morsels.len(),
            ..Default::default()
        };
        (morsels, stats)
    }
}

#[derive(Debug)]
struct LazyManifestsMorsel {
    projection: Option<Vec<usize>>,
}

impl CustomMorsel for LazyManifestsMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        1
    }
}

fn lazy_projection(morsel: &IoMorsel) -> exn::Result<Option<&[usize]>, IoError> {
    if let Some(morsel) = morsel.downcast_custom::<LazyManifestsMorsel>() {
        return Ok(morsel.projection.as_deref());
    }
    exn::bail!(IoError::internal(
        "Iceberg metadata relation received an unexpected morsel"
    ))
}

/// Streaming [`TableSource`] for the Iceberg `$manifests` metadata relation.
struct IcebergManifestsTableSource {
    name: String,
    schema: Schema,
    manifests: LazyManifests,
}

fn manifests_col_value(col_idx: usize, m: &ManifestListEntry) -> exn::Result<ScalarValue, IoError> {
    let optional =
        |count: Option<i64>| count.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64);
    Ok(match col_idx {
        0 => ScalarValue::Int32(m.content),
        1 => ScalarValue::Utf8(m.manifest_path.clone()),
        2 => ScalarValue::Int64(m.manifest_length),
        3 => ScalarValue::Int32(m.partition_spec_id),
        4 => ScalarValue::Int64(m.added_snapshot_id),
        5 => ScalarValue::Int32(m.added_files_count.unwrap_or(-1)),
        6 => ScalarValue::Int32(m.existing_files_count.unwrap_or(-1)),
        7 => ScalarValue::Int32(m.deleted_files_count.unwrap_or(-1)),
        8 => optional(m.added_rows_count),
        9 => optional(m.existing_rows_count),
        10 => ScalarValue::Int64(m.deleted_rows_count.unwrap_or(-1)),
        11 => json_variant(&serde_json::Value::Array(
            m.partitions
                .iter()
                .flatten()
                .map(|s| {
                    serde_json::json!({
                        "contains_null": s.contains_null,
                        "contains_nan": s.contains_nan,
                        "lower_bound": s.lower_bound.as_deref().map(hex_encode),
                        "upper_bound": s.upper_bound.as_deref().map(hex_encode),
                    })
                })
                .collect(),
        ))?,
        other => exn::bail!(IoError::internal(format!(
            "Invalid $manifests column index {other}"
        ))),
    })
}

/// Streaming [`TableSource`] for the Iceberg `$partitions` metadata relation. It holds one
/// manifest and the totals of each partition in memory.
struct IcebergPartitionsTableSource {
    name: String,
    schema: Schema,
    manifests: LazyManifests,
    snap_ts_by_id: HashMap<i64, i64>,
    all_schemas: Vec<IcebergSchema>,
}

#[derive(Default)]
struct PartitionTotals {
    partition: serde_json::Value,
    record_count: i64,
    file_count: i32,
    total_data_file_size_in_bytes: i64,
    pos_del_records: i64,
    pos_del_files: i32,
    eq_del_records: i64,
    eq_del_files: i32,
    /// Timestamp in milliseconds and snapshot ID.
    last_updated: Option<(i64, i64)>,
}

impl PartitionTotals {
    fn add(&mut self, entry: &ManifestEntry, updated: Option<(i64, i64)>) {
        let df = &entry.data_file;
        match df.content {
            0 => {
                self.total_data_file_size_in_bytes = self
                    .total_data_file_size_in_bytes
                    .saturating_add(df.file_size_in_bytes);
                self.record_count = self.record_count.saturating_add(df.record_count);
                self.file_count = self.file_count.saturating_add(1);
            }
            1 => {
                self.pos_del_records = self.pos_del_records.saturating_add(df.record_count);
                self.pos_del_files = self.pos_del_files.saturating_add(1);
            }
            2 => {
                self.eq_del_records = self.eq_del_records.saturating_add(df.record_count);
                self.eq_del_files = self.eq_del_files.saturating_add(1);
            }
            _ => {}
        }
        self.last_updated = self.last_updated.max(updated);
    }

    fn col_value(&self, col_idx: usize, spec_id: i32) -> exn::Result<ScalarValue, IoError> {
        Ok(match col_idx {
            0 => json_variant(&self.partition)?,
            1 => ScalarValue::Int32(spec_id),
            2 => ScalarValue::Int64(self.record_count),
            3 => ScalarValue::Int32(self.file_count),
            4 => ScalarValue::Int64(self.total_data_file_size_in_bytes),
            5 => ScalarValue::Int64(self.pos_del_records),
            6 => ScalarValue::Int32(self.pos_del_files),
            7 => ScalarValue::Int64(self.eq_del_records),
            8 => ScalarValue::Int32(self.eq_del_files),
            9 => self
                .last_updated
                .map_or(ScalarValue::Null(DataType::TimestampMicros), |(ms, _)| {
                    ScalarValue::TimestampMicros(ms_to_micros(ms))
                }),
            10 => self
                .last_updated
                .map_or(ScalarValue::Null(DataType::Int64), |(_, id)| {
                    ScalarValue::Int64(id)
                }),
            other => exn::bail!(IoError::internal(format!(
                "Invalid $partitions column index {other}"
            ))),
        })
    }
}

/// The parts of [`TableSource`] both lazy relations share.
macro_rules! lazy_manifests_source {
    () => {
        fn supports_stable_rescan(&self) -> bool {
            true
        }

        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            &self.name
        }

        fn schema(&self) -> &Schema {
            &self.schema
        }

        /// Unknown without reading the manifest list, which only a scan does.
        fn estimated_size_bytes(&self) -> Option<u64> {
            None
        }

        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            self.manifests.row_count()
        }

        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            Ok(self.manifests.plan(req.projection))
        }

        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            let mut out = Vec::new();
            self.read_morsel_streaming(morsel, batch_size, usize::MAX, &mut |batch| {
                out.push(batch);
                Ok(true)
            })?;
            Ok(out)
        }
    };
}

impl TableSource for IcebergManifestsTableSource {
    lazy_manifests_source!();

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        _max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let projection = lazy_projection(morsel)?;
        let manifests = self.manifests.read_list()?;
        stream_projected_iter(
            &self.schema,
            projection,
            &manifests,
            batch_size,
            |col_idx, m| manifests_col_value(col_idx, m),
            on_batch,
        )
        .map(drop)
    }
}

impl TableSource for IcebergPartitionsTableSource {
    lazy_manifests_source!();

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        _max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let projection = lazy_projection(morsel)?;
        let budget = goose_vector::ScanByteBudget::current();
        let mut groups: BTreeMap<(i32, String), PartitionTotals> = BTreeMap::new();
        let mut processed = 0usize;
        for manifest in self.manifests.read_list()? {
            for entry in self.manifests.read_manifest(&manifest, &self.all_schemas)? {
                processed = processed.wrapping_add(1);
                if processed.is_multiple_of(256) {
                    check_metadata_scan_active()?;
                }
                if entry.status == 2 {
                    continue;
                }
                let partition = partition_to_json(&entry.data_file.partition);
                let key_str = partition.to_string();
                let snapshot = entry.snapshot_id.unwrap_or(manifest.added_snapshot_id);
                let updated = self.snap_ts_by_id.get(&snapshot).map(|&ms| (ms, snapshot));
                let group_key = (manifest.partition_spec_id, key_str);
                match groups.entry(group_key) {
                    std::collections::btree_map::Entry::Occupied(mut occ) => {
                        occ.get_mut().add(&entry, updated);
                    }
                    std::collections::btree_map::Entry::Vacant(vac) => {
                        let key_bytes = vac.key().1.len();
                        budget.charge(
                            std::mem::size_of::<(i32, String)>()
                                + std::mem::size_of::<PartitionTotals>()
                                + key_bytes.saturating_mul(2),
                        )?;
                        let totals = vac.insert(PartitionTotals {
                            partition,
                            ..Default::default()
                        });
                        totals.add(&entry, updated);
                    }
                }
            }
        }
        stream_projected_iter(
            &self.schema,
            projection,
            groups,
            batch_size,
            |col_idx, ((spec_id, _), totals)| totals.col_value(col_idx, *spec_id),
            on_batch,
        )
        .map(drop)
    }
}
