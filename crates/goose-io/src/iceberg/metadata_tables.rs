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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::IoError;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::resolve_iceberg_location;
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
    /// Materializes one of the five read-only Apache Iceberg metadata relations
    /// (`snapshots`, `history`, `files`, `manifests`, `partitions`) for this table.
    pub fn open_metadata_table(
        &self,
        canonical_name: &str,
        kind: IcebergMetadataTable,
    ) -> exn::Result<MemoryTableSource, IoError> {
        let metadata = self.load_current_metadata()?;
        let schema = kind.schema();
        let rows = match kind {
            IcebergMetadataTable::Snapshots => build_snapshots_rows(&metadata)?,
            IcebergMetadataTable::History => build_history_rows(&metadata),
            IcebergMetadataTable::Files => self.build_files_rows(&metadata)?,
            IcebergMetadataTable::Manifests => self.build_manifests_rows(&metadata)?,
            IcebergMetadataTable::Partitions => self.build_partitions_rows(&metadata)?,
        };
        let batches = if rows.is_empty() {
            Vec::new()
        } else {
            vec![build_batch(&schema, rows)?]
        };
        Ok(MemoryTableSource::new(canonical_name, schema, batches))
    }

    fn load_current_metadata(&self) -> exn::Result<IcebergTableMetadata, IoError> {
        let location = self
            .metadata_location()
            .ok_or_else(|| IoError::invalid_sql("Iceberg metadata unavailable on this source"))?;
        if let Some(store) = self.object_store() {
            IcebergTableMetadata::load_from_store(store, location)
        } else {
            IcebergTableMetadata::load_from_file(Path::new(location))
        }
    }

    fn current_manifests(
        &self,
        metadata: &IcebergTableMetadata,
    ) -> exn::Result<Vec<ManifestListEntry>, IoError> {
        let Some(snapshot) = metadata.resolve_snapshot(None)? else {
            return Ok(Vec::new());
        };
        let ml_key = resolve_iceberg_location(
            self.table_dir(),
            Some(self.table_location()),
            &snapshot.manifest_list,
        );
        read_manifest_list_at(self.object_store(), &ml_key)
    }

    fn build_files_rows(
        &self,
        metadata: &IcebergTableMetadata,
    ) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
        let manifest_list = self.current_manifests(metadata)?;
        let field_types = field_types_for_metadata(metadata);
        let mut rows = Vec::new();
        for manifest in &manifest_list {
            let m_key = resolve_iceberg_location(
                self.table_dir(),
                Some(self.table_location()),
                &manifest.manifest_path,
            );
            let entries = read_snapshot_manifest_at_with_schemas(
                self.object_store(),
                &m_key,
                manifest,
                None,
                &metadata.schemas,
            )?;
            for entry in entries {
                if entry.status == 2 {
                    continue;
                }
                let df = entry.data_file;
                let part_json = partition_to_json(&df.partition);
                rows.push(vec![
                    ScalarValue::Int32(df.content),
                    ScalarValue::Utf8(df.file_path),
                    ScalarValue::Utf8(df.file_format),
                    ScalarValue::Int32(manifest.partition_spec_id),
                    json_variant(&part_json)?,
                    ScalarValue::Int64(df.record_count),
                    ScalarValue::Int64(df.file_size_in_bytes),
                    json_variant(&i32_i64_map_to_json(&df.column_sizes))?,
                    json_variant(&i32_i64_map_to_json(&df.value_counts))?,
                    json_variant(&i32_i64_map_to_json(&df.null_value_counts))?,
                    json_variant(&i32_i64_map_to_json(&df.nan_value_counts))?,
                    json_variant(&bounds_map_to_json(&df.lower_bounds, &field_types))?,
                    json_variant(&bounds_map_to_json(&df.upper_bounds, &field_types))?,
                    json_variant(&serde_json::json!(df.split_offsets))?,
                    json_variant(&serde_json::json!(df.equality_ids))?,
                    df.referenced_data_file
                        .map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                ]);
            }
        }
        Ok(rows)
    }

    fn build_manifests_rows(
        &self,
        metadata: &IcebergTableMetadata,
    ) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
        let manifest_list = self.current_manifests(metadata)?;
        let mut rows = Vec::with_capacity(manifest_list.len());
        for m in manifest_list {
            let summaries = match &m.partitions {
                Some(list) => serde_json::Value::Array(
                    list.iter()
                        .map(|s| {
                            serde_json::json!({
                                "contains_null": s.contains_null,
                                "contains_nan": s.contains_nan,
                                "lower_bound": s.lower_bound.as_deref().map(hex_encode),
                                "upper_bound": s.upper_bound.as_deref().map(hex_encode),
                            })
                        })
                        .collect(),
                ),
                None => serde_json::Value::Array(Vec::new()),
            };
            rows.push(vec![
                ScalarValue::Int32(m.content),
                ScalarValue::Utf8(m.manifest_path),
                ScalarValue::Int64(m.manifest_length),
                ScalarValue::Int32(m.partition_spec_id),
                ScalarValue::Int64(m.added_snapshot_id),
                ScalarValue::Int32(m.added_files_count),
                ScalarValue::Int32(m.existing_files_count),
                ScalarValue::Int32(m.deleted_files_count),
                m.added_rows_count
                    .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                m.existing_rows_count
                    .map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                ScalarValue::Int64(m.deleted_rows_count),
                json_variant(&summaries)?,
            ]);
        }
        Ok(rows)
    }

    fn build_partitions_rows(
        &self,
        metadata: &IcebergTableMetadata,
    ) -> exn::Result<Vec<Vec<ScalarValue>>, IoError> {
        let manifest_list = self.current_manifests(metadata)?;
        let snap_ts_by_id: HashMap<i64, i64> = metadata
            .snapshots
            .iter()
            .map(|s| (s.snapshot_id, s.timestamp_ms))
            .collect();

        #[derive(Default)]
        struct PartitionAcc {
            partition_json: serde_json::Value,
            record_count: i64,
            file_count: i32,
            total_data_file_size_in_bytes: i64,
            pos_del_records: i64,
            pos_del_files: i32,
            eq_del_records: i64,
            eq_del_files: i32,
            last_updated: Option<(i64, i64)>, // (timestamp_ms, snapshot_id)
        }

        let mut groups: BTreeMap<(i32, String), PartitionAcc> = BTreeMap::new();
        for manifest in &manifest_list {
            let m_key = resolve_iceberg_location(
                self.table_dir(),
                Some(self.table_location()),
                &manifest.manifest_path,
            );
            let entries = read_snapshot_manifest_at_with_schemas(
                self.object_store(),
                &m_key,
                manifest,
                None,
                &metadata.schemas,
            )?;
            for entry in entries {
                if entry.status == 2 {
                    continue;
                }
                let df = &entry.data_file;
                let part_json = partition_to_json(&df.partition);
                let part_key = serde_json::to_string(&part_json).unwrap_or_default();
                let acc = groups
                    .entry((manifest.partition_spec_id, part_key))
                    .or_insert_with(|| PartitionAcc {
                        partition_json: part_json,
                        ..Default::default()
                    });
                match df.content {
                    0 => {
                        acc.record_count = acc.record_count.saturating_add(df.record_count);
                        acc.file_count = acc.file_count.saturating_add(1);
                        acc.total_data_file_size_in_bytes = acc
                            .total_data_file_size_in_bytes
                            .saturating_add(df.file_size_in_bytes);
                    }
                    1 => {
                        acc.pos_del_records = acc.pos_del_records.saturating_add(df.record_count);
                        acc.pos_del_files = acc.pos_del_files.saturating_add(1);
                    }
                    2 => {
                        acc.eq_del_records = acc.eq_del_records.saturating_add(df.record_count);
                        acc.eq_del_files = acc.eq_del_files.saturating_add(1);
                    }
                    _ => {}
                }
                let sid = entry.snapshot_id.unwrap_or(manifest.added_snapshot_id);
                if let Some(&ts_ms) = snap_ts_by_id.get(&sid) {
                    let candidate = (ts_ms, sid);
                    if acc.last_updated.is_none_or(|prev| candidate > prev) {
                        acc.last_updated = Some(candidate);
                    }
                }
            }
        }

        let mut rows = Vec::with_capacity(groups.len());
        for ((spec_id, _), acc) in groups {
            let (last_at, last_sid) = match acc.last_updated {
                Some((ts_ms, sid)) => (
                    ScalarValue::TimestampMicros(ms_to_micros(ts_ms)),
                    ScalarValue::Int64(sid),
                ),
                None => (
                    ScalarValue::Null(DataType::TimestampMicros),
                    ScalarValue::Null(DataType::Int64),
                ),
            };
            rows.push(vec![
                json_variant(&acc.partition_json)?,
                ScalarValue::Int32(spec_id),
                ScalarValue::Int64(acc.record_count),
                ScalarValue::Int32(acc.file_count),
                ScalarValue::Int64(acc.total_data_file_size_in_bytes),
                ScalarValue::Int64(acc.pos_del_records),
                ScalarValue::Int32(acc.pos_del_files),
                ScalarValue::Int64(acc.eq_del_records),
                ScalarValue::Int32(acc.eq_del_files),
                last_at,
                last_sid,
            ]);
        }
        Ok(rows)
    }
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
