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
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::OnceLock;

use datasketches::common::NumStdDev;
use datasketches::theta::CompactThetaSketch;
use goose_ir::ColumnStatistics;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::source::PlannedFilePruning;
use parking_lot::Mutex;
use serde_json::Value;

use self::ReadError::Ignored;
use crate::IoError;
use crate::iceberg::deletion_vector::PUFFIN_MAGIC;
use crate::iceberg::deletion_vector::validate_puffin_tail;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::reader::IcebergTableSource;

const THETA: &str = "apache-datasketches-theta-v1";
// Limit each compressed and decompressed metadata allocation during preparation.
const MAX_BYTES: usize = 8 << 20;
// Limit cold manifest reads for statistics and for each explained scan.
const PLANNING_MANIFEST_BYTES: i64 = 256 * 1024;

impl IcebergTableSource {
    pub(crate) fn manifest_file_pruning(
        &self,
        filters: &[Expr],
    ) -> exn::Result<Option<PlannedFilePruning>, IoError> {
        // An empty table has no snapshot statistics yet. Worker payloads and
        // compaction sources can represent only part of an existing snapshot.
        if self.statistics.is_none() {
            let empty = self.current_snapshot_id.is_none_or(|id| id < 0)
                && self.manifest_list.is_empty()
                && self.allowed_keys.is_none();
            return Ok(empty.then_some(PlannedFilePruning::default()));
        }

        // Check the complete budget first. Repeating EXPLAIN must not incrementally
        // warm a large snapshot until the answer changes.
        let mut counts = PlannedFilePruning::default();
        let mut remaining = PLANNING_MANIFEST_BYTES;
        let mut surviving = Vec::new();
        let may_mix_deletes = self.data_manifests_may_mix_deletes();
        for &idx in &self.data_manifest_indices {
            let entry = &self.manifest_list[idx];
            // An append may inherit an incomplete total-data-files summary. Use
            // list counts or cached data for manifests the scan needn't parse.
            let pruned = self.can_prune_data_manifest(entry, filters);
            if pruned || filters.is_empty() {
                let Some(files) = self.live_data_file_count(idx, may_mix_deletes) else {
                    return Ok(None);
                };
                counts.total_files += files;
                if pruned {
                    counts.pruned_files += files;
                }
                continue;
            }
            if !self.manifest_cache.read().contains_key(&idx) {
                if !(1..=remaining).contains(&entry.manifest_length) {
                    return Ok(None);
                }
                remaining -= entry.manifest_length;
            }
            surviving.push(idx);
        }
        for idx in surviving {
            check_cancelled()?;
            let parsed = match self.load_manifest_cached(idx) {
                Ok(parsed) => parsed,
                Err(err) if interrupted(err.code) => return Err(err),
                Err(_) => return Ok(None),
            };
            counts.total_files += parsed.data.len();
            counts.pruned_files += parsed
                .data
                .iter()
                .filter(|(file, _)| self.is_data_file_pruned(file, filters))
                .count();
        }
        Ok(Some(counts))
    }
}

pub(crate) struct SnapshotStatistics {
    snapshot: i64,
    files: Vec<Value>,
    preparing: Mutex<()>,
    prepared: OnceLock<Prepared>,
}

#[derive(Default)]
pub(crate) struct Prepared {
    pub(crate) distinct_counts: HashMap<i32, Estimate<u64>>,
    pub(crate) bounds: HashMap<usize, ColumnStatistics>,
    pub(crate) ignored: Vec<&'static str>,
}

impl Prepared {
    fn ignore(&mut self, reason: &'static str) {
        if !self.ignored.contains(&reason) {
            self.ignored.push(reason);
        }
    }
}

impl SnapshotStatistics {
    pub(crate) fn new(snapshot: i64, metadata: &IcebergTableMetadata) -> Self {
        let files = metadata
            .extra
            .get("statistics")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|file| file.get("snapshot-id").and_then(Value::as_i64) == Some(snapshot))
            .cloned()
            .collect();
        Self {
            snapshot,
            files,
            preparing: Mutex::new(()),
            prepared: OnceLock::new(),
        }
    }

    pub(crate) fn get(&self) -> Option<&Prepared> {
        self.prepared.get()
    }

    pub(crate) fn prepare(&self, table: &IcebergTableSource) -> exn::Result<(), IoError> {
        if self.get().is_some() {
            return Ok(());
        }
        check_cancelled()?;
        let _guard = loop {
            check_cancelled()?;
            let wait = crate::object_store::io_deadline()
                .remaining_ms()
                .map_or(std::time::Duration::from_millis(10), |ms| {
                    std::time::Duration::from_millis(ms.min(10))
                });
            if let Some(guard) = self.preparing.try_lock_for(wait) {
                break guard;
            }
        };
        if self.get().is_some() {
            return Ok(());
        }
        let mut result = Prepared::default();
        for file in &self.files {
            check_cancelled()?;
            if let Err(err) = read_statistics_file(table, self.snapshot, file, &mut result) {
                match err {
                    ReadError::Ignored(reason) => result.ignore(reason),
                    ReadError::Interrupted(err) => return Err(err),
                }
            }
        }
        if table.all_schemas.len() == 1
            && table.allowed_keys.is_none()
            && !table.data_manifest_indices.is_empty()
        {
            let mut remaining = PLANNING_MANIFEST_BYTES;
            let mut within_budget = true;
            for &index in &table.data_manifest_indices {
                if !table.manifest_cache.read().contains_key(&index) {
                    let len = table.manifest_list[index].manifest_length;
                    if !(1..=remaining).contains(&len) {
                        result.ignore("cold-manifest-budget");
                        within_budget = false;
                        break;
                    }
                    remaining -= len;
                }
            }
            if within_budget {
                let mut accumulators: Vec<goose_function::stats::PlanningStatsAccumulator> = (0
                    ..table.schema.len())
                    .map(|_| goose_function::stats::PlanningStatsAccumulator::new())
                    .collect();
                let mut complete = true;
                for &index in &table.data_manifest_indices {
                    check_cancelled()?;
                    match table.load_manifest_cached(index) {
                        Ok(manifest) => {
                            for (tracked, _) in &manifest.data {
                                let part_spec = table.partition_specs.get(&tracked.spec_id);
                                for (col, acc) in accumulators.iter_mut().enumerate() {
                                    let unit = table.decode_file_column_stats(
                                        col,
                                        &tracked.file,
                                        part_spec,
                                    );
                                    acc.push(unit);
                                }
                            }
                        }
                        Err(err) if interrupted(err.code) => return Err(err),
                        Err(_) => {
                            result.ignore("manifest-unavailable");
                            complete = false;
                            break;
                        }
                    }
                }
                if complete {
                    for (col, acc) in accumulators.into_iter().enumerate() {
                        if let Some(bounds) = acc.finish() {
                            result.bounds.insert(col, bounds);
                        }
                    }
                }
            }
        }
        check_cancelled()?;
        self.prepared.get_or_init(|| result);
        Ok(())
    }
}

fn check_cancelled() -> exn::Result<(), IoError> {
    if goose_vector::ScanByteBudget::current()
        .read_cancellation()
        .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    {
        return Err(IoError::new(ErrorCode::Cancelled, "Statistics read cancelled").into());
    }
    if crate::object_store::io_deadline().remaining_ms() == Some(0) {
        return Err(IoError::new(ErrorCode::Cancelled, "Statistics read deadline exceeded").into());
    }
    Ok(())
}

fn interrupted(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::Cancelled
            | ErrorCode::Expired
            | ErrorCode::QuotaExceeded
            | ErrorCode::MemoryLimitExceeded
    )
}

enum ReadError {
    Ignored(&'static str),
    Interrupted(exn::Exn<IoError>),
}

impl From<exn::Exn<IoError>> for ReadError {
    fn from(e: exn::Exn<IoError>) -> Self {
        if interrupted(e.code) {
            Self::Interrupted(e)
        } else {
            Self::Ignored("puffin-read-failed")
        }
    }
}

fn read_range(
    table: &IcebergTableSource,
    key: &str,
    offset: u64,
    len: usize,
) -> Result<bytes::Bytes, ReadError> {
    if len > MAX_BYTES {
        return Err(ReadError::Ignored("puffin-range-too-large"));
    }
    check_cancelled()?;
    if let Some(store) = &table.store {
        let bytes = crate::object_store::admitted_range(store, key, offset, len)?;
        return if bytes.len() == len {
            Ok(bytes)
        } else {
            Err(ReadError::Ignored("puffin-short-read"))
        };
    }
    let mut file = crate::local_io::AdmittedFile::open(std::path::Path::new(key))
        .map_err(|_| ReadError::Ignored("puffin-read-failed"))?;
    let mut bytes = vec![0; len];
    file.seek(SeekFrom::Start(offset))
        .and_then(|_| file.read_exact(&mut bytes))
        .map_err(|_| ReadError::Ignored("puffin-read-failed"))?;
    Ok(bytes.into())
}

fn field(blob: &Value, snapshot: i64) -> Option<i32> {
    if blob.get("type")?.as_str()? != THETA || blob.get("snapshot-id")?.as_i64()? != snapshot {
        return None;
    }
    let [field] = blob.get("fields")?.as_array()?.as_slice() else {
        return None;
    };
    i32::try_from(field.as_i64()?).ok()
}

fn ndv(blob: &Value) -> Option<u64> {
    let raw = blob.get("properties")?.get("ndv")?.as_str()?;
    raw.bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| raw.parse().ok())
        .flatten()
}

fn decoded<'a>(bytes: &'a [u8], codec: Option<&str>) -> Option<Cow<'a, [u8]>> {
    let reader: Box<dyn Read + '_> = match codec {
        None => return Some(Cow::Borrowed(bytes)),
        Some("lz4") => Box::new(lz4_flex::frame::FrameDecoder::new(bytes)),
        Some("zstd") => {
            let mut decoder = zstd::stream::read::Decoder::new(bytes).ok()?;
            decoder.window_log_max(MAX_BYTES.ilog2()).ok()?;
            Box::new(decoder)
        }
        _ => return None,
    };
    let mut result = Vec::new();
    reader
        .take((MAX_BYTES + 1) as u64)
        .read_to_end(&mut result)
        .ok()?;
    (result.len() <= MAX_BYTES).then_some(Cow::Owned(result))
}

fn read_statistics_file(
    table: &IcebergTableSource,
    snapshot: i64,
    file: &Value,
    out: &mut Prepared,
) -> Result<(), ReadError> {
    if file.get("key-metadata").is_some_and(|v| !v.is_null()) {
        return Err(Ignored("puffin-encrypted"));
    }
    let declarations = file
        .get("blob-metadata")
        .and_then(Value::as_array)
        .ok_or(Ignored("puffin-missing-blob-metadata"))?;
    let mut wanted = std::collections::BTreeSet::new();
    let source = Provenance::IcebergTheta { snapshot };
    for blob in declarations {
        let Some(id) = field(blob, snapshot) else {
            continue;
        };
        if let Some(point) = ndv(blob) {
            out.distinct_counts.insert(
                id,
                Estimate::Sketch {
                    point,
                    interval: None,
                    source,
                },
            );
        } else {
            wanted.insert(id);
        }
    }
    wanted.retain(|id| !out.distinct_counts.contains_key(id));
    if wanted.is_empty() {
        return Ok(());
    }
    let path = file
        .get("statistics-path")
        .and_then(Value::as_str)
        .ok_or(Ignored("puffin-missing-path"))?;
    let key = table
        .resolve_checked_location(path)
        .map_err(|_| Ignored("puffin-location-denied"))?;
    let (json, start) = read_footer(table, &key, file)?;
    for blob in json
        .get("blobs")
        .and_then(Value::as_array)
        .ok_or(Ignored("puffin-invalid-footer"))?
    {
        let Some(id) = field(blob, snapshot).filter(|id| wanted.remove(id)) else {
            continue;
        };
        match read_sketch(table, &key, start, blob, source) {
            Ok(estimate) => {
                out.distinct_counts.insert(id, estimate);
            }
            Err(Ignored(reason)) => out.ignore(reason),
            Err(e) => return Err(e),
        }
    }
    if !wanted.is_empty() {
        out.ignore("puffin-missing-matching-blob");
    }
    Ok(())
}

fn size_field(file: &Value, key: &str) -> Result<u64, ReadError> {
    file.get(key)
        .and_then(Value::as_u64)
        .ok_or(Ignored("puffin-invalid-range"))
}

fn read_footer(
    table: &IcebergTableSource,
    key: &str,
    file: &Value,
) -> Result<(Value, u64), ReadError> {
    let size = size_field(file, "file-size-in-bytes")?;
    let len = size_field(file, "file-footer-size-in-bytes")?;
    let start = size
        .checked_sub(len)
        .filter(|&n| n >= 4 && len >= 16)
        .ok_or(Ignored("puffin-invalid-footer"))?;
    if read_range(table, key, 0, 4)?.as_ref() != PUFFIN_MAGIC {
        return Err(Ignored("puffin-invalid-header"));
    }
    let footer = read_range(
        table,
        key,
        start,
        usize::try_from(len).map_err(|_| Ignored("puffin-range-too-large"))?,
    )?;
    let end = footer.len() - 12;
    if &footer[..4] != PUFFIN_MAGIC
        || validate_puffin_tail(&footer[end..], size, 4).ok() != Some(start)
    {
        return Err(Ignored("puffin-invalid-footer"));
    }
    let codec = match &footer[end + 4..end + 8] {
        [0, 0, 0, 0] => None,
        [1, 0, 0, 0] => Some("lz4"),
        _ => return Err(Ignored("puffin-unsupported-footer-flags")),
    };
    let payload = decoded(&footer[4..end], codec).ok_or(Ignored("puffin-invalid-footer"))?;
    Ok((
        serde_json::from_slice(&payload).map_err(|_| Ignored("puffin-invalid-footer"))?,
        start,
    ))
}

fn read_sketch(
    table: &IcebergTableSource,
    key: &str,
    footer_start: u64,
    blob: &Value,
    source: Provenance,
) -> Result<Estimate<u64>, ReadError> {
    let from = size_field(blob, "offset")?;
    let n = size_field(blob, "length")?;
    if from < 4 || from.checked_add(n).is_none_or(|e| e > footer_start) {
        return Err(Ignored("puffin-invalid-range"));
    }
    let bytes = read_range(
        table,
        key,
        from,
        usize::try_from(n).map_err(|_| Ignored("puffin-range-too-large"))?,
    )?;
    let bytes = decoded(
        &bytes,
        blob.get("compression-codec").and_then(Value::as_str),
    )
    .ok_or(Ignored("puffin-unsupported-or-invalid-compression"))?;
    let sketch =
        CompactThetaSketch::deserialize(&bytes).map_err(|_| Ignored("puffin-invalid-sketch"))?;
    Ok(Estimate::Sketch {
        point: sketch.estimate().round() as u64,
        interval: Some((
            sketch.lower_bound(NumStdDev::Two).floor() as u64,
            sketch.upper_bound(NumStdDev::Two).ceil() as u64,
        )),
        source,
    })
}
