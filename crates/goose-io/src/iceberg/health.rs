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
//! `goose.delete_row_ratio`, `goose.unclustered_bytes`).
//!
//! Format and units match `goose_iceberg_spec::summary` and serverless `Auto-Optimize`
//! evaluators so maintenance planners can evaluate compaction debt from `metadata.json`
//! alone with zero manifest I/O.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

use goose_iceberg_spec::SUMMARY_DELETE_ROW_RATIO;
use goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY;
use goose_iceberg_spec::SUMMARY_PUFFIN_DV_FILES;
use goose_iceberg_spec::SUMMARY_SMALL_DATA_FILES;
use goose_iceberg_spec::SUMMARY_UNCLUSTERED_BYTES;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;

use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::bound;
use crate::iceberg::compact::canonical_partition_key;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::iceberg_schema_to_ir;

/// Data files strictly smaller than 64 MiB count toward `goose.small_data_files`.
pub const SMALL_DATA_FILE_BYTES: u64 = 64 << 20;

const RATIO_SCALE: u128 = 1_000_000;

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

/// Deterministic physical table-health watermarks written to every Iceberg `Snapshot.summary`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PhysicalHealthWatermarks {
    pub(crate) small_data_files: u64,
    pub(crate) puffin_dv_files: u64,
    /// Deleted-row ratio scaled by `1_000_000` (`0..=1_000_000`), half-up rounded.
    pub(crate) delete_row_ratio_micros: u32,
    pub(crate) unclustered_bytes: u64,
}

impl PhysicalHealthWatermarks {
    /// Formats `delete_row_ratio_micros` as a fixed 6-decimal ratio (`0.000000`..=`1.000000`).
    pub(crate) fn delete_row_ratio_string(&self) -> String {
        let clamped = self.delete_row_ratio_micros.min(RATIO_SCALE as u32);
        format!("{}.{:06}", clamped / 1_000_000, clamped % 1_000_000)
    }

    /// Writes all four canonical `goose.*` health watermarks into an Iceberg snapshot summary.
    pub(crate) fn write_to_summary(&self, summary: &mut HashMap<String, String>) {
        summary.insert(
            SUMMARY_SMALL_DATA_FILES.to_owned(),
            self.small_data_files.to_string(),
        );
        summary.insert(
            SUMMARY_PUFFIN_DV_FILES.to_owned(),
            self.puffin_dv_files.to_string(),
        );
        summary.insert(
            SUMMARY_DELETE_ROW_RATIO.to_owned(),
            self.delete_row_ratio_string(),
        );
        summary.insert(
            SUMMARY_UNCLUSTERED_BYTES.to_owned(),
            self.unclustered_bytes.to_string(),
        );
    }
}

/// Computes half-up rounded deleted-row ratio scaled by `1_000_000` (`0..=1_000_000`).
pub(crate) fn delete_row_ratio_micros(total_records: u64, deleted_rows: u64) -> u32 {
    if total_records == 0 || deleted_rows == 0 {
        return 0;
    }
    let total = u128::from(total_records);
    let deleted = u128::from(deleted_rows.min(total_records));
    let scaled = deleted
        .saturating_mul(RATIO_SCALE)
        .saturating_add(total / 2)
        / total;
    u32::try_from(scaled.min(RATIO_SCALE)).unwrap_or(RATIO_SCALE as u32)
}

/// Returns `true` when `entry` is an Iceberg v3 Puffin deletion vector entry.
pub(crate) fn is_puffin_dv_entry(entry: &ManifestEntry) -> bool {
    entry.data_file.content == 1
        && (entry.data_file.file_format.eq_ignore_ascii_case("PUFFIN")
            || entry.data_file.content_offset.is_some())
}

/// Returns `true` when `meta` declares a non-empty identity default sort order.
pub(crate) fn has_default_identity_sort_order(meta: &IcebergTableMetadata) -> bool {
    !default_identity_sort_fields(meta).is_empty()
}

fn default_identity_sort_fields(
    meta: &IcebergTableMetadata,
) -> Vec<(IcebergField, DataType, bool)> {
    let Some(id) = meta
        .extra
        .get("default-sort-order-id")
        .and_then(|v| v.as_i64())
        .filter(|&id| id > 0)
    else {
        return Vec::new();
    };
    let Some(fields) = meta
        .extra
        .get("sort-orders")
        .and_then(|v| v.as_array())
        .and_then(|orders| orders.iter().find(|o| o["order-id"] == id))
        .and_then(|o| o["fields"].as_array())
    else {
        return Vec::new();
    };
    let Ok(schema) = meta.current_schema() else {
        return Vec::new();
    };
    let Ok((ir, _)) = iceberg_schema_to_ir(schema) else {
        return Vec::new();
    };
    let mut keys = Vec::new();
    for key in fields.iter().filter(|key| key["transform"] == "identity") {
        if let Some((idx, field)) = schema
            .fields
            .iter()
            .enumerate()
            .find(|(_, f)| key["source-id"] == f.id)
        {
            keys.push((
                field.clone(),
                ir.fields[idx].data_type.clone(),
                key["direction"] == "desc",
            ));
        }
    }
    keys
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Endpoint {
    Asc(ScalarValue),
    Desc(Reverse<ScalarValue>),
}

/// Computes bytes of live data files that are unclustered with respect to `meta`'s default sort
/// order (files missing valid sort-key bounds or overlapping another file's sort-key interval
/// within the same partition). Returns `0` for tables without an identity default sort order.
pub(crate) fn compute_unclustered_bytes_for_entries(
    meta: &IcebergTableMetadata,
    data: &[(i32, &ManifestEntry)],
) -> u64 {
    let keys = default_identity_sort_fields(meta);
    if keys.is_empty() || data.is_empty() {
        return 0;
    }

    type PartitionKey = (i32, BTreeMap<String, Option<ScalarValue>>);
    let mut by_partition: BTreeMap<PartitionKey, Vec<&ManifestEntry>> = BTreeMap::new();
    for &(spec_id, entry) in data {
        let key = (spec_id, canonical_partition_key(&entry.data_file.partition));
        by_partition.entry(key).or_default().push(entry);
    }

    let mut unclustered_bytes = 0u64;
    for entries in by_partition.into_values() {
        let mut bounded: Vec<(Vec<Endpoint>, Vec<Endpoint>, u64)> = Vec::new();
        for entry in entries {
            let file = &entry.data_file;
            let size = u64::try_from(file.file_size_in_bytes.max(0)).unwrap_or(0);
            let bounds = keys
                .iter()
                .map(|(field, ty, desc)| {
                    let lo = bound(field, file.lower_bounds.get(&field.id)?, ty)?;
                    let hi = bound(field, file.upper_bounds.get(&field.id)?, ty)?;
                    if lo > hi {
                        return None;
                    }
                    if *desc {
                        Some((Endpoint::Desc(Reverse(hi)), Endpoint::Desc(Reverse(lo))))
                    } else {
                        Some((Endpoint::Asc(lo), Endpoint::Asc(hi)))
                    }
                })
                .collect::<Option<Vec<_>>>()
                .map(|pairs| pairs.into_iter().unzip::<_, _, Vec<_>, Vec<_>>());
            match bounds {
                Some((lo, hi)) => bounded.push((lo, hi, size)),
                None => unclustered_bytes = unclustered_bytes.saturating_add(size),
            }
        }

        bounded.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let mut overlapped = vec![false; bounded.len()];
        let mut max_end: Option<(&[Endpoint], usize)> = None;
        for (idx, (lo, hi, _)) in bounded.iter().enumerate() {
            if let Some((prev_max, prev_idx)) = max_end
                && prev_max >= lo.as_slice()
            {
                overlapped[idx] = true;
                overlapped[prev_idx] = true;
            }
            if max_end.is_none_or(|(prev_max, _)| hi.as_slice() > prev_max) {
                max_end = Some((hi.as_slice(), idx));
            }
        }
        for (idx, &(_, _, size)) in bounded.iter().enumerate() {
            if overlapped[idx] {
                unclustered_bytes = unclustered_bytes.saturating_add(size);
            }
        }
    }
    unclustered_bytes
}

/// Computes all four canonical physical health watermarks from complete live snapshot entries.
pub(crate) fn compute_physical_health(
    meta: &IcebergTableMetadata,
    data: &[(i32, &ManifestEntry)],
    deletes: &[&ManifestEntry],
) -> PhysicalHealthWatermarks {
    let mut small_data_files = 0u64;
    let mut total_records = 0u64;
    for &(_, entry) in data {
        let size = u64::try_from(entry.data_file.file_size_in_bytes.max(0)).unwrap_or(0);
        if size < SMALL_DATA_FILE_BYTES {
            small_data_files = small_data_files.saturating_add(1);
        }
        let rows = u64::try_from(entry.data_file.record_count.max(0)).unwrap_or(0);
        total_records = total_records.saturating_add(rows);
    }

    let mut puffin_paths = BTreeSet::<&str>::new();
    let mut deleted_rows = 0u64;
    for &entry in deletes {
        if is_puffin_dv_entry(entry) {
            puffin_paths.insert(entry.data_file.file_path.as_str());
        }
        if matches!(entry.data_file.content, 1 | 2) {
            let rows = u64::try_from(entry.data_file.record_count.max(0)).unwrap_or(0);
            deleted_rows = deleted_rows.saturating_add(rows);
        }
    }

    PhysicalHealthWatermarks {
        small_data_files,
        puffin_dv_files: u64::try_from(puffin_paths.len()).unwrap_or(u64::MAX),
        delete_row_ratio_micros: delete_row_ratio_micros(total_records, deleted_rows),
        unclustered_bytes: compute_unclustered_bytes_for_entries(meta, data),
    }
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
