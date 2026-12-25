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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::fmt;
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_io::OpenDalObjectStore;
use goose_io::ParquetTableSource;
use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;
use serde_json::Value;

use super::JobRecord;
use super::JobState;
use crate::ControlError;
use crate::QueryExecutionResponse;
use crate::scalar_to_json;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageError {
    Expired,
    Io(String),
}

impl fmt::Display for PageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Expired => f.write_str("Inline results expired"),
            Self::Io(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for PageError {}

impl From<exn::Exn<goose_io::IoError>> for PageError {
    fn from(err: exn::Exn<goose_io::IoError>) -> Self {
        Self::Io(err.message.clone())
    }
}

struct Entry {
    id: String,
    bytes: usize,
    batches: Arc<Vec<RowVector>>,
}
#[derive(Default)]
struct Cache {
    entries: VecDeque<Entry>,
    size: usize,
}

struct DiskResult {
    path: PathBuf,
    // A reader can outlive its JobRecord. Keep ownership until the last reader is done.
    _directory_lock: Arc<File>,
}
impl Drop for DiskResult {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub struct Results {
    pub(super) remote: Option<Arc<OpenDalObjectStore>>,
    pub(super) lease: Option<Arc<super::lease::StateLease>>,
    pub(super) directory: Option<PathBuf>,
    directory_lock: Option<Arc<File>>,
    files: Mutex<std::collections::HashMap<String, Arc<DiskResult>>>,
    inline_limit: usize,
    total_limit: usize,
    cache: Mutex<Cache>,
    views: Mutex<super::view::ViewCache>,
}
impl Results {
    pub fn new(dir: Option<&Path>, inline: usize, total: usize) -> exn::Result<Self, ControlError> {
        let mut results = Self::memory(inline, total);
        if let Some(root) = dir {
            if root.as_os_str().is_empty() {
                exn::bail!(ControlError::invalid_sql(
                    "scratch directory must not be empty"
                ));
            }
            let path = std::path::absolute(root.join("results")).map_err(|e| {
                ControlError::internal(format!("Cannot resolve scratch directory: {e}"))
            })?;
            let io = |e: std::io::Error| {
                ControlError::internal(format!("Cannot initialize scratch results: {e}"))
            };
            if path.symlink_metadata().is_ok_and(|meta| !meta.is_dir()) {
                exn::bail!(ControlError::invalid_sql(
                    "Scratch results must be a directory"
                ));
            }
            results.prepare_directory(&path)?;
            let lock = goose_io::sink::open_lock_file(&path.join(".owner.lock")).map_err(io)?;
            lock.try_lock().map_err(|e| {
                ControlError::internal(format!("Cannot acquire scratch results directory: {e}"))
            })?;
            for entry in std::fs::read_dir(&path).map_err(io)? {
                let entry = entry.map_err(io)?;
                if entry.file_name() == ".owner.lock" {
                    continue;
                }
                if entry.file_type().map_err(io)?.is_dir() {
                    std::fs::remove_dir_all(entry.path()).map_err(io)?;
                } else {
                    std::fs::remove_file(entry.path()).map_err(io)?;
                }
            }
            results.directory_lock = Some(Arc::new(lock));
            results.directory = Some(path);
        }
        Ok(results)
    }
    pub fn memory(inline: usize, total: usize) -> Self {
        let view_limit = (total / 2).max(4 << 20);
        Self {
            directory: None,
            directory_lock: None,
            files: Mutex::default(),
            remote: None,
            lease: None,
            inline_limit: inline,
            total_limit: total,
            cache: Mutex::default(),
            views: Mutex::new(super::view::ViewCache::new(
                super::view::MAX_VIEW_CACHE_ENTRIES,
                view_limit,
            )),
        }
    }
    pub fn writer(&self, id: &str, schema: &Schema, force: bool) -> ResultWriter {
        ResultWriter {
            id: id.into(),
            schema: schema.clone(),
            remote: self.remote.clone(),
            lease: self.lease.clone(),
            directory: self.directory.clone().zip(self.directory_lock.clone()),
            inline_limit: self.inline_limit.min(self.total_limit),
            force,
            bytes: 0,
            rows: 0,
            inline: Vec::new(),
            spill: None,
        }
    }

    pub fn save(
        &self,
        id: &str,
        q: &QueryExecutionResponse,
        force: bool,
        cancel: &AtomicBool,
    ) -> exn::Result<Option<String>, ControlError> {
        let mut writer = self.writer(id, &q.schema, force);
        for batch in &q.batches {
            if cancel.load(Ordering::Acquire) && !q.committed {
                exn::bail!(ControlError::cancelled("Job cancelled"));
            }
            writer.push(batch.clone())?;
        }
        writer.finish(self)
    }
    fn prepare_directory(&self, dir: &Path) -> exn::Result<(), ControlError> {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder
            .create(dir)
            .map_err(|e| exn::Exn::new(ControlError::internal(e.to_string())))
    }
    /// Prunes Parquet spills whose owning jobs have been evicted from the job store.
    pub fn prune_expired_files(&self, store: &dyn super::JobStore) {
        self.files.lock().retain(|id, _| store.contains(id));
        self.views.lock().retain_jobs(|id| store.contains(id));
    }

    pub fn discard(&self, id: &str) {
        self.files.lock().remove(id);
        // A discarded result written before this coordinator lost the state
        // lease now belongs to the replacement; do not delete its object.
        let still_held = self
            .lease
            .as_deref()
            .is_none_or(|lease| lease.ensure_held().is_ok());
        if still_held && let Some(store) = self.remote.clone() {
            let uri = result_uri(&store, id);
            let _ = goose_io::run_io(async move { store.delete_object(&uri).await });
        }
        self.views.lock().remove_job(id);
        let mut cache = self.cache.lock();
        if let Some(pos) = cache.entries.iter().position(|entry| entry.id == id)
            && let Some(entry) = cache.entries.remove(pos)
        {
            cache.size -= entry.bytes;
        }
    }

    fn is_available(&self, r: &JobRecord) -> bool {
        if r.state != JobState::Succeeded {
            return false;
        }
        if r.total_rows == 0 {
            return true;
        }
        if let Some(path) = &r.result_uri {
            if let Some(store) = &self.remote {
                *path == result_uri(store, &r.job_id)
            } else {
                self.files
                    .lock()
                    .get(&r.job_id)
                    .is_some_and(|f| f.path.is_file())
            }
        } else {
            self.cache.lock().entries.iter().any(|e| e.id == r.job_id)
        }
    }

    pub(super) fn query_view(
        &self,
        r: &JobRecord,
        filters: &[super::view::ResultFilterSpec],
        sort: Option<&super::view::ResultSortSpec>,
        max_rows: usize,
        max_bytes: usize,
    ) -> exn::Result<(ResultData, usize), ControlError> {
        if r.state != JobState::Succeeded {
            exn::bail!(ControlError::internal("Results are not ready"));
        }
        if filters.is_empty() && sort.is_none() {
            let data = self.open(r).map_err(ControlError::from)?;
            return Ok((data, r.total_rows));
        }
        let schema = logical_schema(&r.columns).map_err(ControlError::from)?;
        let compiled = super::view::compile_view(&r.job_id, &schema, filters, sort)?;
        if !self.is_available(r) {
            self.views.lock().remove_job(&r.job_id);
            exn::bail!(ControlError::expired("Results expired"));
        }
        if let Some((cached_schema, batches, total_rows)) =
            self.views.lock().get(&compiled.cache_key)
        {
            return Ok((ResultData::from_inline(cached_schema, batches), total_rows));
        }
        let data = self.open(r).map_err(ControlError::from)?;
        let view = super::view::execute_view(
            data,
            &compiled,
            r.total_rows,
            r.result.total_bytes,
            max_rows,
            max_bytes,
        )?;
        let out_schema = Arc::clone(&view.schema);
        let out_batches = Arc::clone(&view.batches);
        let total_rows = view.total_rows;
        self.views.lock().insert(super::view::CachedView {
            key: compiled.cache_key,
            schema: view.schema,
            batches: view.batches,
            total_rows: view.total_rows,
            bytes: view.bytes,
        });
        Ok((ResultData::from_inline(out_schema, out_batches), total_rows))
    }
    pub fn open(&self, r: &JobRecord) -> Result<ResultData, PageError> {
        if r.state != JobState::Succeeded {
            return Err(PageError::Io("Results are not ready".into()));
        }
        let schema = Arc::new(logical_schema(&r.columns)?);
        let storage = if r.total_rows == 0 {
            Storage::Inline(Arc::default())
        } else if let Some(batches) = self.cached(&r.job_id) {
            Storage::Inline(batches)
        } else if let Some(path) = &r.result_uri {
            if let Some(store) = &self.remote {
                if *path != result_uri(store, &r.job_id) {
                    return Err(PageError::Expired);
                }
                let source = ParquetTableSource::open_keys_with_object_store(
                    "result",
                    vec![path.clone()],
                    store.clone(),
                    Default::default(),
                )?;
                Storage::Parquet(Box::new(source), None)
            } else {
                let file = self
                    .files
                    .lock()
                    .get(&r.job_id)
                    .cloned()
                    .ok_or(PageError::Expired)?;
                if !file.path.is_file() {
                    return Err(PageError::Expired);
                }
                let source = ParquetTableSource::open("result", vec![file.path.clone()])?;
                Storage::Parquet(Box::new(source), Some(file))
            }
        } else {
            return Err(PageError::Expired);
        };
        Ok(ResultData { schema, storage })
    }

    pub fn cached(&self, id: &str) -> Option<Arc<Vec<RowVector>>> {
        let mut cache = self.cache.lock();
        let pos = cache.entries.iter().position(|e| e.id == id)?;
        let entry = cache.entries.remove(pos)?;
        let batches = entry.batches.clone();
        cache.entries.push_back(entry);
        Some(batches)
    }

    pub fn page(
        &self,
        r: &JobRecord,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<Vec<Value>>, PageError> {
        self.open(r)?.json_page(offset, limit, None)
    }

    pub fn column_stats(&self, r: &JobRecord) -> Result<JobColumnStats, PageError> {
        let data = self.open(r)?;
        column_stats_from_opener(&data.schema.clone(), || self.open(r))
    }

    pub(super) fn column_stats_filtered(
        &self,
        r: &JobRecord,
        filters: &[super::view::ResultFilterSpec],
        max_rows: usize,
        max_bytes: usize,
    ) -> exn::Result<JobColumnStats, ControlError> {
        if filters.is_empty() {
            return self
                .column_stats(r)
                .map_err(|e| ControlError::from(e).into());
        }
        let (data, _) = self.query_view(r, filters, None, max_rows, max_bytes)?;
        let schema = Arc::clone(&data.schema);
        let Storage::Inline(batches) = data.storage else {
            unreachable!("filtered view always materializes inline batches");
        };
        column_stats_from_opener(&schema, || {
            Ok(ResultData::from_inline(
                Arc::clone(&schema),
                Arc::clone(&batches),
            ))
        })
        .map_err(|e| ControlError::from(e).into())
    }
}

impl From<PageError> for ControlError {
    fn from(err: PageError) -> Self {
        match err {
            PageError::Expired => Self::expired("Results expired"),
            PageError::Io(msg) => Self::internal(msg),
        }
    }
}

fn column_stats_from_opener(
    schema: &Schema,
    mut open: impl FnMut() -> Result<ResultData, PageError>,
) -> Result<JobColumnStats, PageError> {
    const MAX_NUMERIC_DISTINCT: usize = 65_536;
    const MAX_CAT_DISTINCT: usize = 10_000;

    let mut accs: Vec<ColStatsAcc> = schema
        .fields
        .iter()
        .map(|f| ColStatsAcc::new(f.name.clone(), &f.data_type))
        .collect();
    let mut total_rows = 0usize;

    open()?.visit(0, usize::MAX, |batch| {
        total_rows += batch.num_rows;
        for (c, acc) in accs.iter_mut().enumerate() {
            let Some(vec) = batch.columns.get(c) else {
                continue;
            };
            for row in 0..batch.num_rows {
                let val = vec.get_scalar(row);
                acc.observe(&val, MAX_NUMERIC_DISTINCT, MAX_CAT_DISTINCT);
            }
        }
        Ok(())
    })?;

    let mut need_hist = false;
    for a in &mut accs {
        if a.prepare_histogram() {
            need_hist = true;
        }
    }
    if need_hist {
        open()?.visit(0, usize::MAX, |batch| {
            for (c, acc) in accs.iter_mut().enumerate() {
                if acc.hist_bins <= 1 {
                    continue;
                }
                let Some(vec) = batch.columns.get(c) else {
                    continue;
                };
                for row in 0..batch.num_rows {
                    let val = vec.get_scalar(row);
                    acc.observe_histogram(&val);
                }
            }
            Ok(())
        })?;
    }

    Ok(JobColumnStats {
        total_rows,
        columns: accs.into_iter().map(|a| a.finish(total_rows)).collect(),
    })
}

#[derive(serde::Serialize)]
pub struct JobColumnStats {
    pub total_rows: usize,
    pub columns: Vec<ColumnStatsDto>,
}

#[derive(serde::Serialize)]
pub struct HistogramBinDto {
    pub from: f64,
    pub to: f64,
    pub count: usize,
}

#[derive(serde::Serialize)]
pub struct TopValueDto {
    pub label: String,
    pub count: usize,
    pub pct: f64,
}

#[derive(serde::Serialize)]
pub struct ColumnStatsDto {
    pub name: String,
    pub data_type: String,
    pub non_null: usize,
    pub null_count: usize,
    pub null_pct: f64,
    pub distinct: usize,
    pub distinct_capped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<Vec<HistogramBinDto>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_values: Option<Vec<TopValueDto>>,
}

struct ColStatsAcc {
    name: String,
    data_type: String,
    numeric: bool,
    non_null: usize,
    null_count: usize,
    num_min: f64,
    num_max: f64,
    num_sum: f64,
    num_distinct: HashSet<u64>,
    cat_freq: HashMap<String, usize>,
    distinct_capped: bool,
    hist_bins: usize,
    hist_counts: Vec<usize>,
}

fn is_numeric_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal(_, _)
    )
}

fn scalar_as_f64(val: &ScalarValue) -> Option<f64> {
    let n = match val {
        ScalarValue::Int8(v) => f64::from(*v),
        ScalarValue::Int16(v) => f64::from(*v),
        ScalarValue::Int32(v) => f64::from(*v),
        ScalarValue::Int64(v) => *v as f64,
        ScalarValue::UInt8(v) => f64::from(*v),
        ScalarValue::UInt16(v) => f64::from(*v),
        ScalarValue::UInt32(v) => f64::from(*v),
        ScalarValue::UInt64(v) => *v as f64,
        ScalarValue::Float32(v) => f64::from(*v),
        ScalarValue::Float64(v) => *v,
        ScalarValue::Decimal128(v, _, scale) => (*v as f64) / 10_f64.powi(i32::from(*scale)),
        _ => return None,
    };
    n.is_finite().then_some(n)
}

fn scalar_label(val: &ScalarValue) -> String {
    match val {
        ScalarValue::Utf8(s) => s.clone(),
        ScalarValue::Boolean(b) => b.to_string(),
        other => match scalar_to_json(other) {
            Value::String(s) => s,
            Value::Null => String::new(),
            v => v.to_string(),
        },
    }
}

fn fmt_num_stat(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 {
        format!("{}", n as i64)
    } else {
        format!("{n:.2}")
    }
}

impl ColStatsAcc {
    fn new(name: String, dt: &DataType) -> Self {
        Self {
            name,
            data_type: dt.to_string(),
            numeric: is_numeric_type(dt),
            non_null: 0,
            null_count: 0,
            num_min: f64::INFINITY,
            num_max: f64::NEG_INFINITY,
            num_sum: 0.0,
            num_distinct: HashSet::new(),
            cat_freq: HashMap::new(),
            distinct_capped: false,
            hist_bins: 0,
            hist_counts: Vec::new(),
        }
    }

    fn observe(&mut self, val: &ScalarValue, max_num_distinct: usize, max_cat_distinct: usize) {
        if matches!(val, ScalarValue::Null(_)) {
            self.null_count += 1;
            return;
        }
        self.non_null += 1;
        if self.numeric {
            if let Some(n) = scalar_as_f64(val) {
                if n < self.num_min {
                    self.num_min = n;
                }
                if n > self.num_max {
                    self.num_max = n;
                }
                self.num_sum += n;
                let bits = if n == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    n.to_bits()
                };
                if self.num_distinct.len() < max_num_distinct {
                    self.num_distinct.insert(bits);
                } else if !self.num_distinct.contains(&bits) {
                    self.distinct_capped = true;
                }
            }
        } else {
            let key = scalar_label(val);
            if let Some(count) = self.cat_freq.get_mut(&key) {
                *count += 1;
            } else if self.cat_freq.len() < max_cat_distinct {
                self.cat_freq.insert(key, 1);
            } else {
                self.distinct_capped = true;
            }
        }
    }

    fn prepare_histogram(&mut self) -> bool {
        if !self.numeric
            || self.non_null == 0
            || !self.num_min.is_finite()
            || !self.num_max.is_finite()
        {
            return false;
        }
        if self.num_max <= self.num_min {
            self.hist_bins = 1;
            self.hist_counts = vec![self.non_null];
            return false;
        }
        let bins = if !self.distinct_capped && self.num_distinct.len() <= 12 {
            self.num_distinct.len().max(2)
        } else {
            12
        };
        self.hist_bins = bins;
        self.hist_counts = vec![0; bins];
        true
    }

    fn observe_histogram(&mut self, val: &ScalarValue) {
        let Some(n) = scalar_as_f64(val) else {
            return;
        };
        let span = self.num_max - self.num_min;
        if span <= 0.0 || self.hist_bins == 0 {
            return;
        }
        let idx = (((n - self.num_min) / span) * (self.hist_bins as f64))
            .floor()
            .clamp(0.0, (self.hist_bins - 1) as f64) as usize;
        self.hist_counts[idx] += 1;
    }

    fn finish(self, total_rows: usize) -> ColumnStatsDto {
        let null_pct = if total_rows > 0 {
            (self.null_count as f64 / total_rows as f64) * 100.0
        } else {
            0.0
        };
        let (distinct, min, max, avg, histogram, top_values) = if self.numeric {
            let has_num = self.non_null > 0 && self.num_min.is_finite() && self.num_max.is_finite();
            let histogram = if has_num && !self.hist_counts.is_empty() {
                let bins = self.hist_counts.len();
                let width = if bins == 1 {
                    0.0
                } else {
                    (self.num_max - self.num_min) / (bins as f64)
                };
                Some(
                    self.hist_counts
                        .into_iter()
                        .enumerate()
                        .map(|(i, count)| HistogramBinDto {
                            from: self.num_min + (i as f64) * width,
                            to: if i + 1 == bins {
                                self.num_max
                            } else {
                                self.num_min + ((i + 1) as f64) * width
                            },
                            count,
                        })
                        .collect(),
                )
            } else {
                None
            };
            (
                self.num_distinct.len(),
                has_num.then(|| fmt_num_stat(self.num_min)),
                has_num.then(|| fmt_num_stat(self.num_max)),
                has_num.then_some(self.num_sum / (self.non_null as f64)),
                histogram,
                None,
            )
        } else {
            let distinct = self.cat_freq.len();
            let mut entries: Vec<(String, usize)> = self.cat_freq.into_iter().collect();
            entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let top_values = entries
                .into_iter()
                .take(6)
                .map(|(label, count)| TopValueDto {
                    label,
                    count,
                    pct: if self.non_null > 0 {
                        (count as f64 / self.non_null as f64) * 100.0
                    } else {
                        0.0
                    },
                })
                .collect();
            (distinct, None, None, None, None, Some(top_values))
        };
        ColumnStatsDto {
            name: self.name,
            data_type: self.data_type,
            non_null: self.non_null,
            null_count: self.null_count,
            null_pct,
            distinct,
            distinct_capped: self.distinct_capped,
            min,
            max,
            avg,
            histogram,
            top_values,
        }
    }
}

fn result_uri(store: &OpenDalObjectStore, id: &str) -> String {
    format!(
        "{}/results/{id}.parquet",
        store.root_uri().expect("state root")
    )
}

/// Batches belong to the attempt until finish publishes the completed result.
pub struct ResultWriter {
    id: String,
    schema: Schema,
    remote: Option<Arc<OpenDalObjectStore>>,
    lease: Option<Arc<super::lease::StateLease>>,
    directory: Option<(PathBuf, Arc<File>)>,
    inline_limit: usize,
    force: bool,
    bytes: usize,
    rows: usize,
    inline: Vec<RowVector>,
    spill: Option<SpillWriter>,
}

struct SpillWriter {
    parquet: StreamingParquetWriter,
    file: Option<DiskResult>,
    schema: Arc<Schema>,
}

impl SpillWriter {
    fn push(&mut self, mut out: RowVector) -> exn::Result<(), ControlError> {
        for col in &mut out.columns {
            if col.data_type() == DataType::Null {
                *col = Vector::new_null(DataType::Utf8, out.num_rows);
            }
        }
        out.schema = self.schema.clone();
        self.parquet
            .write_batch(&out)
            .map_err(ControlError::from_io)
    }
}

impl ResultWriter {
    pub fn rows(&self) -> usize {
        self.rows
    }

    fn start_spill(&mut self) -> exn::Result<(), ControlError> {
        if !super::is_valid_job_id(&self.id) {
            exn::bail!(ControlError::invalid_sql("Invalid job ID"));
        }
        if self.remote.is_some()
            && let Some(lease) = &self.lease
        {
            lease.ensure_held()?;
        }
        if self.directory.is_none() && self.remote.is_none() {
            self.inline.clear();
            let limit = self.inline_limit;
            exn::bail!(ControlError::memory_limit_exceeded(format!(
                "Result exceeds the in-memory result limit ({limit} bytes); use result_mode='stream', add LIMIT, or configure --scratch-dir / --state-uri"
            )));
        }
        // Parquet columns need unique names and a physical representation for untyped NULL.
        let mut schema = self.schema.clone();
        for (i, field) in schema.fields.iter_mut().enumerate() {
            field.name = format!("column_{i}");
            if field.data_type == DataType::Null {
                field.data_type = DataType::Utf8;
                field.nullable = true;
            }
        }
        let file = self.directory.as_ref().map(|(dir, lock)| DiskResult {
            path: dir.join(format!("{}_{}.tmp", self.id, goose_io::new_run_id())),
            _directory_lock: Arc::clone(lock),
        });
        let parquet = match &file {
            Some(file) => StreamingParquetWriter::new(&file.path, &schema, 4096),
            None => {
                let store = self.remote.as_ref().expect("remote spill");
                StreamingParquetWriter::new_remote(
                    store.clone(),
                    result_uri(store, &self.id),
                    &schema,
                    4096,
                )
            }
        }
        .map_err(ControlError::from_io)?;
        let mut spill = SpillWriter {
            parquet,
            file,
            schema: Arc::new(schema),
        };
        if !self.force && self.bytes <= self.inline_limit {
            for batch in &self.inline {
                spill.push(batch.clone())?;
            }
        } else {
            for batch in self.inline.drain(..) {
                spill.push(batch)?;
            }
        }
        self.spill = Some(spill);
        Ok(())
    }

    pub fn push(&mut self, batch: RowVector) -> exn::Result<(), ControlError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let batch = if batch.selection.is_some() {
            batch.compact()
        } else {
            batch
        };
        self.bytes = self.bytes.saturating_add(batch.approx_memory_bytes());
        self.rows = self.rows.saturating_add(batch.num_rows);
        if self.spill.is_none()
            && !self.schema.is_empty()
            && (self.force || self.bytes > self.inline_limit)
        {
            self.start_spill()?;
        }
        if let Some(spill) = &mut self.spill {
            return spill.push(batch);
        }
        for offset in (0..batch.num_rows).step_by(super::CHUNK_ROWS) {
            self.inline
                .push(batch.slice(offset, (batch.num_rows - offset).min(super::CHUNK_ROWS)));
        }
        Ok(())
    }

    pub fn finish(mut self, results: &Results) -> exn::Result<Option<String>, ControlError> {
        let mut uri = None;
        if self.spill.is_none() && (self.force || self.remote.is_some() && !self.schema.is_empty())
        {
            self.start_spill()?;
        }
        if let Some(spill) = self.spill {
            if let Some(mut file) = spill.file {
                spill.parquet.finish().map_err(ControlError::from_io)?;
                let path = file.path.with_extension("parquet");
                std::fs::rename(&file.path, &path)
                    .map_err(|e| exn::Exn::new(ControlError::internal(e.to_string())))?;
                file.path = path;
                let uri = file.path.to_string_lossy().into_owned();
                results.files.lock().insert(self.id, Arc::new(file));
                return Ok(Some(uri));
            }
            if let Some(lease) = &self.lease {
                lease.ensure_held()?;
            }
            spill.parquet.finish().map_err(ControlError::from_io)?;
            uri = Some(result_uri(
                self.remote.as_ref().expect("remote spill"),
                &self.id,
            ));
            if self.force || self.bytes > self.inline_limit {
                return Ok(uri);
            }
        }

        let mut cache = results.cache.lock();
        while cache.size.saturating_add(self.bytes) > results.total_limit
            || cache.entries.len() >= 1024
        {
            let Some(old) = cache.entries.pop_front() else {
                break;
            };
            cache.size -= old.bytes;
        }
        cache.size += self.bytes;
        cache.entries.push_back(Entry {
            id: self.id,
            bytes: self.bytes,
            batches: Arc::new(self.inline),
        });
        Ok(uri)
    }
}

pub(crate) fn lossless_value(v: &ScalarValue) -> Value {
    const SAFE: u64 = (1 << 53) - 1;
    match v {
        ScalarValue::Int64(n) if n.unsigned_abs() > SAFE => Value::String(n.to_string()),
        ScalarValue::UInt64(n) if *n > SAFE => Value::String(n.to_string()),
        ScalarValue::Binary(_) => Value::String(v.to_string().trim_start_matches("\\x").to_owned()),
        v => scalar_to_json(v),
    }
}

pub(crate) fn logical_schema(fields: &[crate::FieldDto]) -> Result<Schema, PageError> {
    let mut logical = Vec::with_capacity(fields.len());
    for f in fields {
        let dt = match f.data_type.as_str() {
            "BOOLEAN" => DataType::Boolean,
            "VARCHAR" | "UTF8" => DataType::Utf8,
            "NULL" => DataType::Null,
            "BINARY" => DataType::Binary,
            "TINYINT" | "INT8" => DataType::Int8,
            "SMALLINT" | "INT16" => DataType::Int16,
            "INTEGER" | "INT32" => DataType::Int32,
            "BIGINT" | "INT64" => DataType::Int64,
            "UINT8" => DataType::UInt8,
            "UINT16" => DataType::UInt16,
            "UINT32" => DataType::UInt32,
            "UINT64" => DataType::UInt64,
            "REAL" | "FLOAT32" => DataType::Float32,
            "DOUBLE" | "FLOAT64" => DataType::Float64,
            "DATE" => DataType::Date32,
            "TIMESTAMP" => DataType::TimestampMicros,
            "VARIANT" => DataType::Variant,
            s => {
                let (p, s) = s
                    .strip_prefix("DECIMAL(")
                    .and_then(|v| v.strip_suffix(')'))
                    .and_then(|v| v.split_once(','))
                    .and_then(|(p, s)| Some((p.parse().ok()?, s.parse().ok()?)))
                    .ok_or_else(|| PageError::Io("Invalid stored result schema".into()))?;
                DataType::Decimal(p, s)
            }
        };
        logical.push(Field::new(&f.name, dt, f.nullable));
    }
    Ok(Schema::new(logical))
}

enum Storage {
    Inline(Arc<Vec<RowVector>>),
    Parquet(Box<ParquetTableSource>, Option<Arc<DiskResult>>),
}
pub struct ResultData {
    pub schema: Arc<Schema>,
    storage: Storage,
}
struct MaterializedParquetTableSource {
    alias: String,
    schema: Arc<Schema>,
    inner: ParquetTableSource,
    // Keep the temporary disk spill file alive for the lifetime of this source.
    _guard: Option<Arc<DiskResult>>,
}

impl TableSource for MaterializedParquetTableSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        &self.alias
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn supports_distributed_scan(&self) -> bool {
        false
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), goose_io::IoError>
    {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        morsel_size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        let mut batches = self.inner.read_morsel(morsel, morsel_size)?;
        let projection = morsel
            .downcast_custom::<goose_io::ParquetMorsel>()
            .and_then(|p| p.projection.as_deref());
        for batch in &mut batches {
            let projected_schema = match projection {
                Some(cols) => Arc::new(Schema::new(
                    cols.iter()
                        .filter_map(|&idx| self.schema.fields.get(idx).cloned())
                        .collect(),
                )),
                None => self.schema.clone(),
            };
            if projected_schema.fields.len() == batch.columns.len() {
                normalize_null_columns(batch, projected_schema);
            }
        }
        Ok(batches)
    }
}

fn normalize_null_columns(batch: &mut RowVector, schema: Arc<Schema>) {
    for (i, f) in schema.fields.iter().enumerate() {
        if f.data_type == DataType::Null {
            batch.columns[i] = Vector::new_null(DataType::Null, batch.num_rows);
        }
    }
    batch.schema = schema;
}

impl ResultData {
    pub fn from_inline(schema: Arc<Schema>, batches: Arc<Vec<RowVector>>) -> Self {
        Self {
            schema,
            storage: Storage::Inline(batches),
        }
    }

    pub(super) fn actual_bytes(&self) -> Option<usize> {
        match &self.storage {
            Storage::Inline(batches) => Some(
                batches
                    .iter()
                    .fold(0usize, |acc, b| acc.saturating_add(b.logical_byte_size())),
            ),
            Storage::Parquet(src, disk) => src
                .estimated_size_bytes()
                .or_else(|| {
                    disk.as_ref()
                        .and_then(|d| std::fs::metadata(&d.path).ok().map(|m| m.len()))
                })
                .and_then(|b| usize::try_from(b).ok()),
        }
    }

    pub fn into_table_source(
        self,
        alias: String,
        stage_budget: &mut usize,
    ) -> Arc<dyn TableSource> {
        match self.storage {
            Storage::Inline(batches) => Arc::new(
                goose_io::MemoryTableSource::new(alias, (*self.schema).clone(), (*batches).clone())
                    .with_stage_budget(stage_budget),
            ),
            Storage::Parquet(src, guard) => Arc::new(MaterializedParquetTableSource {
                alias,
                schema: self.schema,
                inner: *src,
                _guard: guard,
            }),
        }
    }

    pub(crate) fn json_page(
        self,
        offset: usize,
        limit: usize,
        budget: Option<usize>,
    ) -> Result<Vec<Vec<Value>>, PageError> {
        let mut rows = Vec::new();
        let mut encoded = Vec::new();
        let mut remaining = budget;
        self.visit_while(offset, limit, |batch| {
            for i in 0..batch.num_rows {
                let row: Vec<_> = batch.get_row(i).iter().map(lossless_value).collect();
                if let Some(bytes) = &mut remaining {
                    encoded.clear();
                    serde_json::to_writer(&mut encoded, &row)
                        .map_err(|e| PageError::Io(e.to_string()))?;
                    let size = encoded.len() + usize::from(!rows.is_empty());
                    if size > *bytes && !rows.is_empty() {
                        return Ok(false);
                    }
                    *bytes = bytes.saturating_sub(size);
                }
                rows.push(row);
            }
            Ok(true)
        })?;
        Ok(rows)
    }

    pub fn visit(
        self,
        offset: usize,
        remaining: usize,
        mut consume: impl FnMut(RowVector) -> Result<(), PageError>,
    ) -> Result<(), PageError> {
        self.visit_while(offset, remaining, |batch| consume(batch).map(|()| true))
    }

    fn visit_while(
        self,
        mut offset: usize,
        mut remaining: usize,
        mut consume: impl FnMut(RowVector) -> Result<bool, PageError>,
    ) -> Result<(), PageError> {
        let mut emit = |batch: &RowVector, offset: &mut usize, remaining: &mut usize| {
            let start = (*offset).min(batch.num_rows);
            *offset -= start;
            let n = (*remaining).min(batch.num_rows - start);
            if n > 0 {
                let mut slice = batch.slice(start, n);
                slice.schema = self.schema.clone();
                *remaining = if consume(slice)? { *remaining - n } else { 0 };
            }
            Ok::<_, PageError>(())
        };
        match self.storage {
            Storage::Inline(batches) => {
                for b in batches.iter() {
                    if remaining == 0 {
                        break;
                    }
                    emit(b, &mut offset, &mut remaining)?;
                }
            }
            Storage::Parquet(src, _file) => {
                for m in src
                    .plan_morsels(goose_vector::ScanPlanRequest::new(
                        None,
                        &[],
                        super::CHUNK_ROWS,
                    ))?
                    .0
                {
                    if remaining == 0 {
                        break;
                    }
                    let p = m
                        .downcast_custom::<goose_io::ParquetMorsel>()
                        .ok_or_else(|| PageError::Io("Invalid result morsel".into()))?;
                    if offset >= p.num_rows {
                        offset -= p.num_rows;
                        continue;
                    }
                    for mut b in src.read_morsel(&m, 4096)? {
                        normalize_null_columns(&mut b, self.schema.clone());
                        emit(&b, &mut offset, &mut remaining)?;
                        if remaining == 0 {
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
