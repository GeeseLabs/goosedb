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

//! Single-source-of-truth physical compaction health watermarks emitted into Iceberg
//! `Snapshot.summary` (`goose.small_data_files`, `goose.puffin_dv_files`,
//! `goose.delete_row_ratio`, `goose.unclustered_bytes`), delegating to
//! `goose_iceberg_spec::health`.

use goose_iceberg_spec::Literal;
use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
pub(crate) use goose_iceberg_spec::health::PhysicalHealthWatermarks;
pub use goose_iceberg_spec::health::SMALL_DATA_FILE_BYTES;
pub(crate) use goose_iceberg_spec::health::delete_row_ratio_micros;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;

use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergTableMetadata;

const fn const_str_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

// Keep `goose-ir`'s `SinkOptions::IDEMPOTENCY_KEY` locked at compile time to
// `goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY` without violating the core-crate DAG.
const _: () = assert!(const_str_eq(
    SinkOptions::IDEMPOTENCY_KEY,
    SUMMARY_IDEMPOTENCY_KEY,
));

/// Converts an optional Goose IR [`ScalarValue`] partition value into a `goose-iceberg-spec`
/// [`Literal`] for canonical partition grouping.
pub(crate) fn scalar_to_literal(val: Option<&ScalarValue>) -> Literal {
    match val {
        None | Some(ScalarValue::Null(_)) => Literal::Null,
        Some(ScalarValue::Boolean(b)) => Literal::Boolean(*b),
        Some(ScalarValue::Int8(v)) => Literal::Int(i32::from(*v)),
        Some(ScalarValue::Int16(v)) => Literal::Int(i32::from(*v)),
        Some(ScalarValue::Int32(v)) => Literal::Int(*v),
        Some(ScalarValue::Int64(v)) => Literal::Long(*v),
        Some(ScalarValue::UInt8(v)) => Literal::Int(i32::from(*v)),
        Some(ScalarValue::UInt16(v)) => Literal::Int(i32::from(*v)),
        Some(ScalarValue::UInt32(v)) => Literal::Long(i64::from(*v)),
        Some(ScalarValue::UInt64(v)) => Literal::Long(*v as i64),
        Some(ScalarValue::Float32(v)) => Literal::Float(*v),
        Some(ScalarValue::Float64(v)) => Literal::Double(*v),
        Some(ScalarValue::Date32(v)) => Literal::Date(*v),
        Some(ScalarValue::TimestampMicros(v)) => Literal::Timestamp(*v),
        Some(ScalarValue::Decimal128(v, _, _)) => Literal::Decimal(*v),
        Some(ScalarValue::Utf8(s)) => Literal::String(s.clone()),
        Some(ScalarValue::Binary(b)) => Literal::Binary(b.clone()),
        Some(other) => Literal::String(other.to_string()),
    }
}

/// Converts a GooseDB [`ManifestEntry`] into a `goose_iceberg_spec::Entry` carrying partition
/// values, file sizes, row counts, Puffin DV metadata, and column bounds.
pub(crate) fn manifest_entry_to_spec_entry(
    spec_id: i32,
    entry: &ManifestEntry,
) -> goose_iceberg_spec::Entry {
    let df = &entry.data_file;
    let partition = df
        .partition
        .iter()
        .map(|(k, v)| (k.clone(), scalar_to_literal(v.as_ref())))
        .collect();
    let stats = goose_iceberg_spec::manifest::ColumnStats {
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
        ..Default::default()
    };
    goose_iceberg_spec::Entry {
        path: df.file_path.clone(),
        size: u64::try_from(df.file_size_in_bytes.max(0)).unwrap_or(0),
        count: u64::try_from(df.record_count.max(0)).unwrap_or(0),
        content: u64::try_from(df.content.max(0)).unwrap_or(0),
        spec_id,
        partition,
        file_format: Some(df.file_format.clone()),
        offset: df.content_offset.and_then(|o| u64::try_from(o).ok()),
        length: df.content_size_in_bytes.and_then(|l| u64::try_from(l).ok()),
        reference: df.referenced_data_file.clone(),
        equality_ids: df.equality_ids.clone(),
        stats,
        ..goose_iceberg_spec::Entry::default()
    }
}

/// Returns `true` when `entry` is an Iceberg v3 Puffin deletion vector entry.
pub(crate) fn is_puffin_dv_entry(entry: &ManifestEntry) -> bool {
    let spec_entry = goose_iceberg_spec::Entry {
        content: u64::try_from(entry.data_file.content).unwrap_or(u64::MAX),
        file_format: Some(entry.data_file.file_format.clone()),
        offset: entry
            .data_file
            .content_offset
            .and_then(|o| u64::try_from(o).ok()),
        ..goose_iceberg_spec::Entry::default()
    };
    goose_iceberg_spec::health::is_puffin_dv_entry(&spec_entry)
}

/// Returns `true` when `meta` declares a non-empty identity default sort order.
pub(crate) fn has_default_identity_sort_order(meta: &IcebergTableMetadata) -> bool {
    meta.to_schema_sort_spec_metadata()
        .is_ok_and(|spec| goose_iceberg_spec::health::has_default_identity_sort_order(&spec))
}

/// Computes bytes of live data files that are unclustered with respect to `meta`'s default sort
/// order, delegating to [`goose_iceberg_spec::health::compute_unclustered_bytes`].
pub(crate) fn compute_unclustered_bytes_for_entries(
    meta: &IcebergTableMetadata,
    data: &[(i32, &ManifestEntry)],
) -> u64 {
    let Ok(spec_meta) = meta.to_schema_sort_spec_metadata() else {
        return 0;
    };
    let spec_data: Vec<goose_iceberg_spec::Entry> = data
        .iter()
        .map(|&(spec_id, entry)| manifest_entry_to_spec_entry(spec_id, entry))
        .collect();
    let spec_data_refs: Vec<&goose_iceberg_spec::Entry> = spec_data.iter().collect();
    goose_iceberg_spec::health::compute_unclustered_bytes(&spec_meta, &spec_data_refs)
}

/// Computes all four canonical physical health watermarks from complete live snapshot entries.
pub(crate) fn compute_physical_health(
    meta: &IcebergTableMetadata,
    data: &[(i32, &ManifestEntry)],
    deletes: &[&ManifestEntry],
) -> PhysicalHealthWatermarks {
    let Ok(spec_meta) = meta.to_schema_sort_spec_metadata() else {
        return PhysicalHealthWatermarks::default();
    };
    let spec_data: Vec<goose_iceberg_spec::Entry> = data
        .iter()
        .map(|&(spec_id, entry)| manifest_entry_to_spec_entry(spec_id, entry))
        .collect();
    let spec_deletes: Vec<goose_iceberg_spec::Entry> = deletes
        .iter()
        .map(|&entry| manifest_entry_to_spec_entry(0, entry))
        .collect();
    let data_refs: Vec<&goose_iceberg_spec::Entry> = spec_data.iter().collect();
    let delete_refs: Vec<&goose_iceberg_spec::Entry> = spec_deletes.iter().collect();
    goose_iceberg_spec::health::compute_physical_health(&spec_meta, &data_refs, &delete_refs)
}

/// Convenience wrapper over [`compute_physical_health`] for [`TrackedManifestEntry`] slices.
pub(crate) fn compute_physical_health_tracked(
    meta: &IcebergTableMetadata,
    data: &[TrackedManifestEntry],
    deletes: &[TrackedManifestEntry],
) -> PhysicalHealthWatermarks {
    let data_refs: Vec<(i32, &ManifestEntry)> =
        data.iter().map(|d| (d.spec_id, &d.entry)).collect();
    let del_refs: Vec<&ManifestEntry> = deletes.iter().map(|d| &d.entry).collect();
    compute_physical_health(meta, &data_refs, &del_refs)
}
