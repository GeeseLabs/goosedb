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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
pub use goose_parquet::metadata::compressed_leaf_bytes;
pub use goose_parquet::metadata::extract_rg_col_stats_with_order;
#[cfg(feature = "test-utils")]
pub use goose_parquet::metadata::extract_rg_stats;
pub(crate) use goose_parquet::metadata::rg_compressed_bytes;
pub use goose_parquet::metadata::row_group_rows;
use goose_parquet::metadata::validate_chunk_range;
pub(crate) use goose_parquet::schema::ScalarEncoding;
pub(crate) use goose_parquet::schema::map_parquet_type;
pub use goose_parquet::schema::parquet_schema_from_metadata;
pub(crate) use goose_parquet::schema::scalar_encoding;
use goose_vector::eval_memory::ReadBudget;
use goose_vector::eval_memory::ReadReservation;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

use crate::IoError;
use crate::decoded_cache::Cache;
use crate::decoded_cache::Key;
use crate::object_store::ObjectStore;
use crate::object_store::meta_pipeline::local_metadata_threads;
use crate::object_store::meta_pipeline::run_interleaved_fetch_decode;
use crate::parquet_reader::CachedParquetFile;
use crate::pread::PreadFile;

#[cfg(feature = "test-utils")]
pub fn load_remote_files<'a>(
    store: &Arc<dyn ObjectStore>,
    keys: impl ExactSizeIterator<Item = &'a str> + Send,
    listed_sizes: &std::collections::HashMap<String, u64>,
    options: &crate::ObjectStoreScanOptions,
    footer_only: bool,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    let host = crate::parquet_reader::ambient_host();
    let io = crate::IoGlobalContext::of(&host);
    load_remote_files_for_host(&host, &io, store, keys, listed_sizes, options, footer_only)
}

pub fn load_remote_files_for_host<'a>(
    host: &goose_ir::GlobalContext,
    io: &Arc<crate::IoGlobalContext>,
    store: &Arc<dyn ObjectStore>,
    keys: impl ExactSizeIterator<Item = &'a str> + Send,
    listed_sizes: &std::collections::HashMap<String, u64>,
    options: &crate::ObjectStoreScanOptions,
    footer_only: bool,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    let entries: Vec<(&'a str, Option<u64>)> = keys
        .map(|key| (key, listed_sizes.get(key).copied()))
        .collect();
    load_remote_files_with_known_sizes_for_host(
        host,
        io,
        store,
        entries,
        options,
        footer_only,
        None,
        &crate::parquet_reader::uninterrupted,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal helper forwards explicit host/io handles alongside store, entries, options, and schema"
)]
pub(crate) fn load_remote_files_with_known_sizes_for_host(
    host: &goose_ir::GlobalContext,
    io: &Arc<crate::IoGlobalContext>,
    store: &Arc<dyn ObjectStore>,
    entries: Vec<(&str, Option<u64>)>,
    options: &crate::ObjectStoreScanOptions,
    footer_only: bool,
    table_schema: Option<&Schema>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let memory = goose_vector::ContainerMemory::current_for_host(host);
    let capacity = options.effective_max_prefetch_bytes(memory.as_ref());
    let budget = Arc::new(asyncband::semaphore::Semaphore::new(capacity));
    let io = Arc::clone(io);
    let meta_cache = Arc::clone(io.decoded.metadata());
    let initial_read = if footer_only {
        PARQUET_TRAILER_BYTES
    } else {
        PARQUET_FOOTER_PREFETCH_BYTES
    } as usize;
    let width = match options.mode {
        crate::ObjectStoreScanMode::NaiveSerial => 1,
        _ => options.io_concurrency.min(capacity / initial_read).max(1),
    };
    let entries: Vec<(String, Option<u64>)> = entries
        .into_iter()
        .map(|(key, listed_len)| (key.to_owned(), listed_len))
        .collect();
    let request =
        crate::object_store::IoRequestContext::capture().with_tenant(options.tenant.clone());
    let fetch_ctx = (
        Arc::clone(store),
        budget,
        io,
        capacity,
        footer_only,
        ReadBudget::current(),
        Arc::new(request),
    );
    run_interleaved_fetch_decode(
        fetch_ctx,
        entries,
        width,
        |(store, budget, io, capacity, footer_only, memory, request), (key, listed_len)| {
            let listed_len = *listed_len;
            let capacity = *capacity;
            let footer_only = *footer_only;
            Box::pin(async move {
                let estimated_bytes = listed_len
                    .unwrap_or(PARQUET_FOOTER_PREFETCH_BYTES)
                    .min(PARQUET_FOOTER_PREFETCH_BYTES);
                request
                    .clone()
                    .bind(io.read(
                        store.as_ref(),
                        estimated_bytes,
                        fetch_parquet_footer_bytes(
                            memory,
                            store,
                            key,
                            footer_only,
                            listed_len,
                            Some((budget.as_ref(), capacity)),
                        ),
                    ))
                    .await
            })
        },
        |(key, listed_len), raw| {
            interrupt()?;
            let file_version = raw.file_version;
            let (size, meta, footer, tail) =
                decode_parquet_footer_metadata_with_cache(&meta_cache, key, *listed_len, raw)?;
            let mut file = build_cached_parquet_file_with(
                ParquetFileInput {
                    path: PathBuf::from(key),
                    key: key.clone(),
                    pread: None,
                    metadata: meta,
                    footer_and_tail: Some((footer, tail)),
                    file_size: size,
                },
                table_schema,
                interrupt,
            )?;
            file.file_version = file_version;
            Ok(file)
        },
    )
}

const LOCAL_FOOTER_PREFETCH_BYTES: usize = 128 * 1024;
const LOCAL_PARALLEL_OPEN_MIN_FILES: usize = 4;

pub(crate) fn load_local_files_parallel_for_host(
    host: &Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    keys: &[String],
    table_schema: Option<&Schema>,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    load_local_files_parallel_with_for_host(
        host,
        io,
        keys,
        table_schema,
        &crate::parquet_reader::uninterrupted,
    )
}

/// Maps `items` in order on at most `workers` threads, the caller's among them, giving each
/// thread its own `scratch` and the caller's host context and deadline. The first
/// error stops items that have not started.
pub(crate) fn try_map<T: Sync, R: Send + Sync, S>(
    items: &[T],
    workers: usize,
    scratch: impl Fn() -> S + Sync,
    map: impl Fn(&T, &mut S) -> exn::Result<R, IoError> + Sync,
) -> exn::Result<Vec<R>, IoError> {
    let host = crate::parquet_reader::ambient_host();
    try_map_for_host(&host, items, workers, scratch, map)
}

pub(crate) fn try_map_for_host<T: Sync, R: Send + Sync, S>(
    host: &Arc<goose_ir::GlobalContext>,
    items: &[T],
    workers: usize,
    scratch: impl Fn() -> S + Sync,
    map: impl Fn(&T, &mut S) -> exn::Result<R, IoError> + Sync,
) -> exn::Result<Vec<R>, IoError> {
    let workers = workers.min(items.len());
    if workers <= 1 {
        let mut scratch = scratch();
        return items.iter().map(|item| map(item, &mut scratch)).collect();
    }
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let first_error = parking_lot::Mutex::new(None);
    let slots: Vec<std::sync::OnceLock<R>> =
        items.iter().map(|_| std::sync::OnceLock::new()).collect();
    let work = || {
        let mut scratch = scratch();
        while !failed.load(std::sync::atomic::Ordering::Acquire) {
            let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let Some(item) = items.get(idx) else {
                break;
            };
            match map(item, &mut scratch) {
                Ok(value) => {
                    let _ = slots[idx].set(value);
                }
                Err(err) => {
                    first_error.lock().get_or_insert(err);
                    failed.store(true, std::sync::atomic::Ordering::Release);
                }
            }
        }
    };
    let deadline = crate::object_store::io_deadline();
    std::thread::scope(|scope| {
        for _ in 1..workers {
            let work = &work;
            let host = Arc::clone(host);
            scope.spawn(move || {
                let _host = host.enter();
                let _deadline = deadline.replace();
                work();
            });
        }
        work();
    });
    if let Some(err) = first_error.into_inner() {
        return Err(err);
    }
    Ok(slots
        .into_iter()
        .map(|slot| slot.into_inner().expect("every item was mapped"))
        .collect())
}

/// Opens local footers, polling `interrupt` before each file and while decoding it.
pub(crate) fn load_local_files_parallel_with_for_host(
    host: &Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    keys: &[String],
    table_schema: Option<&Schema>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    let workers = if keys.len() < LOCAL_PARALLEL_OPEN_MIN_FILES {
        1
    } else {
        local_metadata_threads(keys.len())
    };
    try_map_for_host(host, keys, workers, Vec::new, |key, scratch| {
        interrupt()?;
        load_local_parquet_file_in(io, key, table_schema, scratch, interrupt)
    })
}

/// Resident BYTE_ARRAY size statistics count the decoded bytes, excluding length
/// prefixes and nulls. Together with lexicographic bounds they constrain NDV.
#[derive(Default)]
pub struct ByteDomain<'a> {
    bounds: Option<(&'a [u8], &'a [u8])>,
    rows: u64,
    bytes: u64,
}
impl<'a> ByteDomain<'a> {
    pub fn add(mut self, stats: &'a ColumnStats, rows: u64, bytes: i64) -> Option<Self> {
        fn as_bytes(v: &ScalarValue) -> Option<&[u8]> {
            match v {
                ScalarValue::Utf8(s) => Some(s.as_bytes()),
                ScalarValue::Binary(b) => Some(b),
                _ => None,
            }
        }
        let lo = as_bytes(stats.min.as_ref()?)?;
        let hi = as_bytes(stats.max.as_ref()?)?;
        self.bounds = Some(
            self.bounds
                .map_or((lo, hi), |(l, h)| (l.min(lo), h.max(hi))),
        );
        self.rows = self
            .rows
            .checked_add(rows.checked_sub(stats.null_count?)?)?;
        self.bytes = self.bytes.checked_add(u64::try_from(bytes).ok()?)?;
        Some(self)
    }

    pub fn ndv(self) -> Option<u64> {
        let (lo, hi) = self.bounds?;
        let prefix = lo.iter().zip(hi).take_while(|(a, b)| a == b).count();
        // All values have the common prefix. When lo extends it, every value
        // has another byte in [lo[prefix], hi[prefix]]. Only this many shortest
        // values exist. Each longer value consumes at least one extra byte.
        let (min_len, shortest) = if let Some(&low) = lo.get(prefix) {
            (prefix + 1, u64::from(hi.get(prefix)?.checked_sub(low)?) + 1)
        } else {
            (prefix, 1)
        };
        let extra = self
            .bytes
            .checked_sub(self.rows.checked_mul(min_len as u64)?)?;
        let bound = shortest.saturating_add(extra);
        (bound < self.rows).then_some(bound)
    }
}

/// Reads local Parquet metadata into a reusable scratch buffer using a single tail `pread`
/// when the footer fits within `LOCAL_FOOTER_PREFETCH_BYTES`, or one exact prefix read for
/// larger footers, avoiding per-file chunk pool allocations and extra `ParquetMetaData` clones.
pub(crate) fn read_local_parquet_metadata_in(
    io: &crate::IoGlobalContext,
    pread: &PreadFile,
    path: &Path,
) -> exn::Result<Arc<ParquetMetaData>, IoError> {
    let mut scratch = Vec::new();
    Ok(read_local_with_exactness_in(
        io,
        pread,
        path,
        &mut scratch,
        &crate::parquet_reader::uninterrupted,
    )?
    .0)
}

#[cfg(feature = "test-utils")]
pub fn read_local_parquet_metadata_with_prefetch(
    pread: &PreadFile,
    path: &Path,
    scratch: &mut Vec<u8>,
    prefetch_bytes: usize,
) -> exn::Result<Arc<ParquetMetaData>, IoError> {
    let metadata = goose_parquet::metadata::read_with_scratch(
        pread,
        path.display(),
        scratch,
        prefetch_bytes,
        |offset, buf| pread.read_exact_at(offset, buf),
    )?;
    Ok(Arc::new(metadata))
}

pub(crate) type ParsedFooter = (
    Arc<ParquetMetaData>,
    Option<Arc<goose_parquet::endpoints::FooterExactness>>,
);

pub(crate) fn read_local_with_exactness(
    pread: &PreadFile,
    path: &Path,
    scratch: &mut Vec<u8>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<ParsedFooter, IoError> {
    read_local_with_exactness_in(
        &crate::parquet_reader::ambient_io(),
        pread,
        path,
        scratch,
        interrupt,
    )
}

pub(crate) fn read_local_with_exactness_in(
    io: &crate::IoGlobalContext,
    pread: &PreadFile,
    path: &Path,
    scratch: &mut Vec<u8>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<ParsedFooter, IoError> {
    // A file can be rewritten in one filesystem timestamp tick. Bind the
    // metadata to the complete footer even for a still-open descriptor.
    let len = parquet::file::reader::Length::len(pread);
    let tail = len.min(LOCAL_FOOTER_PREFETCH_BYTES as u64) as usize;
    scratch.resize(tail, 0);
    pread.read_exact_at(len - tail as u64, scratch)?;
    let total =
        goose_parquet::metadata::footer_length(scratch, len, || path.display().to_string())?;
    let map_err = |err| {
        IoError::data_corruption(format!(
            "Failed to read parquet metadata {}: {err}",
            path.display()
        ))
    };
    let _footer = ReadBudget::current().reserve(total as usize, "Parquet footer")?;
    // Use the general reader for valid footers too large to cache.
    const MAX_BUFFERED: u64 = (64 << 20) + PARQUET_TRAILER_BYTES;
    if total > MAX_BUFFERED {
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(pread)
            .map_err(map_err)?;
        return Ok((Arc::new(meta), None));
    }
    if total > tail as u64 {
        let prefix = total as usize - tail;
        scratch.resize(total as usize, 0);
        scratch.copy_within(..tail, prefix);
        pread.read_exact_at(len - total, &mut scratch[..prefix])?;
    }
    let footer =
        &scratch[scratch.len() - total as usize..scratch.len() - PARQUET_TRAILER_BYTES as usize];
    let key = Key::new(
        &path.to_string_lossy(),
        len,
        footer,
        ("local", pread.version().ok()),
    );
    let cache = io.decoded.metadata();
    let meta = if let Some(hit) = cache.get(key) {
        hit
    } else {
        let parsed = Arc::new(ParquetMetaDataReader::decode_metadata(footer).map_err(map_err)?);
        cache.insert(key, parsed.clone(), parsed.memory_size());
        parsed
    };
    // Preserve interruptible per-group validation even on metadata hits.
    let flags = goose_parquet::endpoints::FooterExactness::decode_interruptible(footer, interrupt)?;
    Ok((meta, flags.map(Arc::new)))
}

fn load_local_parquet_file_in(
    io: &crate::IoGlobalContext,
    key: &str,
    table_schema: Option<&Schema>,
    scratch: &mut Vec<u8>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<CachedParquetFile, IoError> {
    let path = crate::local_path_from_location(key)?;
    let pread = PreadFile::open_for_context(io, &path)?;
    let file_size = parquet::file::reader::Length::len(&pread);
    let (meta, exactness) = read_local_with_exactness_in(io, &pread, &path, scratch, interrupt)?;
    let mut file = build_cached_parquet_file(
        ParquetFileInput {
            path,
            key: key.to_owned(),
            pread: Some(pread),
            metadata: meta,
            footer_and_tail: None,
            file_size,
        },
        table_schema,
    )?;
    file.exactness = exactness;
    Ok(file)
}

/// Loads a single Parquet file without interrupts.
#[cfg(feature = "test-utils")]
pub fn load_single_parquet_file(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    known_size: Option<u64>,
    table_schema: Option<&Schema>,
    footer_only: bool,
) -> exn::Result<CachedParquetFile, IoError> {
    load_single_parquet_file_with_in(
        &crate::parquet_reader::ambient_io(),
        key,
        store,
        known_size,
        table_schema,
        footer_only,
        &crate::parquet_reader::uninterrupted,
    )
}

/// Loads one file's footer, polling `interrupt` while decoding it. With a store, a
/// `known_size` recorded by planning addresses the tail directly, so the read needs no size
/// probe.
pub(crate) fn load_single_parquet_file_with_in(
    io: &Arc<crate::IoGlobalContext>,
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    known_size: Option<u64>,
    table_schema: Option<&Schema>,
    footer_only: bool,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<CachedParquetFile, IoError> {
    if let Some(st) = store {
        let (file_size, meta, raw_footer, tail) =
            load_parquet_metadata_and_tail_with_len_in(io, st, key, footer_only, known_size)?;
        return build_cached_parquet_file_with(
            ParquetFileInput {
                path: PathBuf::from(key),
                key: key.to_owned(),
                pread: None,
                metadata: meta,
                footer_and_tail: Some((raw_footer, tail)),
                file_size,
            },
            table_schema,
            interrupt,
        );
    }

    let mut scratch = Vec::new();
    load_local_parquet_file_in(io, key, table_schema, &mut scratch, interrupt)
}

/// Statistics exactness flags of the `FileMetaData` that ends `footer`, the bytes the
/// metadata was decoded from.
pub(crate) fn footer_exactness(
    footer: &[u8],
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<Option<goose_parquet::endpoints::FooterExactness>, IoError> {
    let Some(trailer) = footer.len().checked_sub(8) else {
        return Ok(None);
    };
    let (len, magic) = footer[trailer..].split_at(4);
    let len = u32::from_le_bytes(len.try_into().expect("four bytes")) as usize;
    let Some(start) = trailer.checked_sub(len).filter(|_| magic == b"PAR1") else {
        return Ok(None);
    };
    goose_parquet::endpoints::FooterExactness::decode_interruptible(
        &footer[start..trailer],
        interrupt,
    )
}

/// Source metadata and handles used to construct a `CachedParquetFile`.
pub struct ParquetFileInput {
    pub path: PathBuf,
    pub key: String,
    pub pread: Option<PreadFile>,
    pub metadata: Arc<ParquetMetaData>,
    pub footer_and_tail: Option<(Bytes, Bytes)>,
    pub file_size: u64,
}

pub fn build_cached_parquet_file(
    input: ParquetFileInput,
    table_schema: Option<&Schema>,
) -> exn::Result<CachedParquetFile, IoError> {
    build_cached_parquet_file_with(input, table_schema, &crate::parquet_reader::uninterrupted)
}

/// [`build_cached_parquet_file`] polling `interrupt` while the retained footer's exactness
/// flags are decoded.
fn build_cached_parquet_file_with(
    input: ParquetFileInput,
    table_schema: Option<&Schema>,
    interrupt: crate::parquet_reader::Interrupt<'_>,
) -> exn::Result<CachedParquetFile, IoError> {
    let ParquetFileInput {
        path,
        key,
        pread,
        metadata,
        footer_and_tail,
        file_size,
    } = input;
    let (file_schema, unsupported) =
        crate::parquet_variant::top_level_parquet_schema_lenient(&metadata)?;
    let root_leaf_ranges = crate::parquet_variant::root_leaf_ranges(&metadata);
    let mut total_rows = 0u64;
    for rg in metadata.row_groups() {
        total_rows = total_rows
            .checked_add(row_group_rows(rg)? as u64)
            .ok_or_else(|| IoError::data_corruption("Parquet file row count overflow"))?;
        for column in rg.columns() {
            validate_chunk_range(column, file_size)?;
        }
    }
    let exactness = match &footer_and_tail {
        Some((footer, _)) => footer_exactness(footer, interrupt)?.map(Arc::new),
        None => None,
    };
    let (footer_bytes, tail_bytes) = footer_and_tail
        .map(|(footer, tail)| (Some(footer), Some(tail)))
        .unwrap_or_default();
    let has_nested = crate::parquet_variant::has_nested_parquet_fields(&metadata);
    let leaf_schema = has_nested.then(|| {
        let roots = metadata
            .file_metadata()
            .schema_descr()
            .root_schema()
            .get_fields();
        let mut fields = Vec::new();
        for (root, range) in root_leaf_ranges.iter().enumerate() {
            let is_flat_scalar = range.len() == 1
                && roots.get(root).is_some_and(|r| {
                    !r.is_group()
                        && r.get_basic_info().repetition() != parquet::basic::Repetition::REPEATED
                });
            if is_flat_scalar {
                fields.push(file_schema.field(root).clone());
            } else {
                for leaf in range.clone() {
                    fields.push(goose_ir::Field::nullable(
                        format!("\0unused_leaf_{leaf}"),
                        DataType::Null,
                    ));
                }
            }
        }
        Schema::new(fields)
    });
    let file_version = pread
        .as_ref()
        .and_then(|p| p.version().ok())
        .map(|(_, version)| version);
    let mut file = CachedParquetFile {
        path,
        key,
        pread,
        arrow_cache: has_nested.then(Arc::default),
        metadata,
        footer_bytes,
        tail_bytes,
        index_cache: Arc::default(),
        file_schema,
        leaf_schema,
        col_map: Vec::new(),
        root_leaf_ranges,
        unsupported,
        exactness,
        stats_types: Arc::from([]),
        col_rg_stats: Arc::from([]),
        total_rows,
        file_size,
        file_version,
    };
    align_file_schema(&mut file, table_schema);
    Ok(file)
}

pub(crate) fn align_file_schema(file: &mut CachedParquetFile, table_schema: Option<&Schema>) {
    let table_schema = table_schema.unwrap_or(&file.file_schema);
    let table_names = std::cell::OnceCell::new();
    let file_names = std::cell::OnceCell::new();
    file.col_map = table_schema
        .fields
        .iter()
        .map(|field| {
            let idx = file.file_schema.index_of(&field.name).or_else(|| {
                let key = field.name.to_ascii_lowercase();
                let table_names = table_names.get_or_init(|| {
                    crate::unique_folded_names(
                        table_schema.fields.iter().map(|f| (f.name.as_str(), ())),
                    )
                });
                table_names.get(&key).copied().flatten()?;
                let file_names = file_names.get_or_init(|| {
                    crate::unique_folded_names(
                        file.file_schema
                            .fields
                            .iter()
                            .enumerate()
                            .map(|(i, f)| (f.name.as_str(), i)),
                    )
                });
                file_names.get(&key).copied().flatten()
            })?;
            if file.file_schema.field(idx).data_type == DataType::Null
                && field.data_type != DataType::Null
                && file.unsupported[idx].is_none()
            {
                // An Arrow null type contains no values of its own.
                None
            } else {
                Some(idx)
            }
        })
        .collect();
    file.stats_types = Arc::from(
        table_schema
            .fields
            .iter()
            .map(|f| f.data_type.clone())
            .collect::<Vec<_>>(),
    );
    file.col_rg_stats = Arc::from(
        (0..table_schema.fields.len())
            .map(|_| std::sync::OnceLock::new())
            .collect::<Vec<_>>(),
    );
}

pub fn read_parquet_schema(path: &Path) -> exn::Result<Schema, IoError> {
    let pread = PreadFile::open(path)?;
    let reader = SerializedFileReader::new(pread).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to parse parquet footer {}: {e}",
            path.display()
        ))
    })?;
    parquet_schema_from_metadata(reader.metadata())
}

pub fn load_parquet_metadata_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
    load_parquet_metadata_from_store_with_len(store, key, None)
}

/// Loads Parquet metadata for an object whose length the caller already knows, so reading it
/// needs no size probe (`HEAD`) before the footer range read.
pub fn load_parquet_metadata_from_store_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    known_len: Option<u64>,
) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
    let (file_len, meta, _, _) =
        load_parquet_metadata_and_tail_with_len(store, key, false, known_len)?;
    Ok((file_len, meta))
}

pub(crate) use goose_parquet::metadata::PARQUET_FOOTER_PREFETCH_BYTES;
pub(crate) use goose_parquet::metadata::PARQUET_MIN_FILE_BYTES;
pub(crate) use goose_parquet::metadata::PARQUET_TRAILER_BYTES;

/// Loads Parquet metadata and raw tail/footer bytes when the caller already knows the object
/// length (from an Iceberg manifest or a listing), so no size probe is needed.
pub(crate) fn load_parquet_metadata_and_tail_with_len(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let io = crate::parquet_reader::ambient_io();
    load_parquet_metadata_and_tail_with_len_in(&io, store, key, footer_only, listed_len)
}

pub(crate) fn load_parquet_metadata_and_tail_with_len_in(
    io: &Arc<crate::IoGlobalContext>,
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let io = Arc::clone(io);
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = crate::object_store::io_deadline();
    let budget = goose_vector::ScanByteBudget::current();
    let memory = ReadBudget::current();
    crate::object_store::run_io(async move {
        crate::object_store::query_read(&budget, deadline, async move {
            let meta_cache = io.decoded.metadata();
            io.read(
                store.as_ref(),
                PARQUET_FOOTER_PREFETCH_BYTES,
                read_parquet_footer_with_cache(
                    meta_cache,
                    &memory,
                    &store,
                    &key,
                    footer_only,
                    listed_len,
                    None,
                ),
            )
            .await
        })
        .await
    })
}

pub(crate) struct RawParquetFooter {
    reservation: ReadReservation,
    pub(crate) file_len: u64,
    pub(crate) file_version: Option<u64>,
    pub(crate) footer_start: u64,
    pub(crate) raw_footer: Bytes,
    pub(crate) tail: Bytes,
}

fn wrap_listed_len_footer_error(
    key: &str,
    listed_len: Option<u64>,
    error: exn::Exn<IoError>,
) -> exn::Exn<IoError> {
    // A length taken from a manifest or a listing is another system's hint.
    // When the object does not match it, point at the hint instead of at the
    // file, but only for outcomes that are about the bytes: a corrupted
    // footer is re-framed, a short or out-of-bounds read stays `Transport`
    // so callers keep retrying with the recorded length named, and anything
    // else (cancelled, expired) is passed through so it is not misreported.
    match (listed_len, error.code) {
        (Some(len), goose_ir::ErrorCode::DataCorruption) => {
            error.raise(IoError::data_corruption(format!(
                "Parquet footer of {} does not match the recorded length {len} bytes (from the \
                 Iceberg manifest or listing)",
                crate::redact_uri(key)
            )))
        }
        (Some(len), goose_ir::ErrorCode::Transport) => error.raise(IoError::transport(format!(
            "reading {} with the recorded length {len} bytes (from the Iceberg manifest \
                 or listing) failed",
            crate::redact_uri(key)
        ))),
        _ => error,
    }
}

async fn read_parquet_footer_with_cache(
    cache: &Cache<Arc<ParquetMetaData>>,
    memory: &ReadBudget,
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let raw =
        fetch_parquet_footer_bytes(memory, store, key, footer_only, listed_len, budget).await?;
    decode_parquet_footer_metadata_with_cache(cache, key, listed_len, raw)
}

/// Fetches raw Parquet footer + tail bytes asynchronously without performing CPU Thrift parsing.
pub(crate) async fn fetch_parquet_footer_bytes(
    memory: &ReadBudget,
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<RawParquetFooter, IoError> {
    fetch_parquet_footer_bytes_inner(memory, store, key, footer_only, listed_len, budget)
        .await
        .map_err(|error| wrap_listed_len_footer_error(key, listed_len, error))
}

/// Parses previously fetched Parquet footer bytes on a CPU worker thread.
pub(crate) fn decode_parquet_footer_metadata(
    key: &str,
    listed_len: Option<u64>,
    raw: RawParquetFooter,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let io = crate::parquet_reader::ambient_io();
    decode_parquet_footer_metadata_with_cache(io.decoded.metadata(), key, listed_len, raw)
}

fn decode_parquet_footer_metadata_with_cache(
    cache: &Cache<Arc<ParquetMetaData>>,
    key: &str,
    listed_len: Option<u64>,
    raw: RawParquetFooter,
) -> exn::Result<(u64, Arc<ParquetMetaData>, Bytes, Bytes), IoError> {
    let RawParquetFooter {
        reservation: _reservation,
        file_len,
        file_version: _,
        footer_start,
        raw_footer,
        tail,
    } = raw;
    let version =
        crate::decoded_cache::Key::new(key, file_len, &raw_footer, ("remote", footer_start));
    if let Some(metadata) = cache.get(version) {
        return Ok((file_len, metadata, raw_footer, tail));
    }
    let meta = goose_parquet::metadata::decode_parquet_footer_metadata(
        raw_footer.clone(),
        footer_start,
        file_len,
    )
    .map_err(|e| {
        wrap_listed_len_footer_error(
            key,
            listed_len,
            exn::Exn::new(IoError::data_corruption(format!(
                "Failed to parse Parquet metadata {}: {e}",
                crate::redact_uri(key)
            ))),
        )
    })?;
    let meta = Arc::new(meta);
    cache.insert(version, meta.clone(), meta.memory_size());
    Ok((file_len, meta, raw_footer, tail))
}

async fn fetch_parquet_footer_bytes_inner(
    memory: &ReadBudget,
    store: &Arc<dyn ObjectStore>,
    key: &str,
    footer_only: bool,
    listed_len: Option<u64>,
    budget: Option<(&asyncband::semaphore::Semaphore, usize)>,
) -> exn::Result<RawParquetFooter, IoError> {
    let limit = if footer_only {
        PARQUET_TRAILER_BYTES
    } else {
        PARQUET_FOOTER_PREFETCH_BYTES
    };
    let too_small = |len: u64| {
        IoError::data_corruption(format!(
            "Parquet file {} too small ({len} bytes)",
            crate::redact_uri(key)
        ))
    };
    // A recorded length addresses the tail directly. Otherwise a suffix read returns the
    // length and the tail in one request, and stores without one take a metadata probe first.
    let suffix = if listed_len.is_none() {
        store
            .try_read_suffix_with_metadata(key, limit as usize)
            .await?
    } else {
        None
    };
    let (file_len, file_version, tail) = match suffix {
        Some((meta, tail)) => (meta.length, meta.version, tail),
        None => {
            let (len, version) = match listed_len {
                Some(len) => (len, None),
                None => {
                    let meta = store.file_metadata(key).await?;
                    (meta.length, meta.version)
                }
            };
            if len < PARQUET_MIN_FILE_BYTES {
                exn::bail!(too_small(len));
            }
            let n = len.min(limit);
            let bytes = store
                .get_with_hint(key, len - n, n as usize, crate::CacheHint::HotMetadata)
                .await?;
            (len, version, bytes)
        }
    };
    if file_len < PARQUET_MIN_FILE_BYTES {
        exn::bail!(too_small(file_len));
    }
    let tail_len = file_len.min(limit) as usize;
    let tail_start = file_len - tail_len as u64;
    crate::object_store::validate_range_len(
        crate::object_store::ByteRange::new(tail_start, tail_len),
        tail.len(),
    )?;
    let total_footer_bytes =
        goose_parquet::metadata::footer_length(&tail, file_len, || crate::redact_uri(key))?;

    let footer_start = file_len - total_footer_bytes;
    // Concurrent discovery shares one byte window. A single oversized footer
    // takes the whole window and can still be opened just as in serial mode.
    let _permit = if let Some((semaphore, capacity)) = budget {
        Some(
            semaphore
                .acquire(
                    usize::try_from(total_footer_bytes)
                        .unwrap_or(usize::MAX)
                        .saturating_mul(2)
                        .clamp(1, capacity),
                )
                .await,
        )
    } else {
        None
    };
    let reservation = memory.reserve(total_footer_bytes as usize, "Parquet footer")?;
    let raw_footer: Bytes = if footer_start >= tail_start {
        let offset = (footer_start - tail_start) as usize;
        tail.slice(offset..)
    } else {
        let missing_len = usize::try_from(tail_start - footer_start).map_err(|_| {
            IoError::data_corruption("Parquet footer prefix exceeds addressable size")
        })?;
        let combined_len = missing_len
            .checked_add(tail.len())
            .ok_or_else(|| IoError::overflow("Parquet footer size overflow"))?;
        let _prefix = memory.reserve(missing_len, "Parquet footer prefix")?;
        let prefix = store
            .get_with_hint(
                key,
                footer_start,
                missing_len,
                crate::CacheHint::HotMetadata,
            )
            .await?;
        crate::object_store::validate_range_len(
            crate::object_store::ByteRange::new(footer_start, missing_len),
            prefix.len(),
        )?;
        let mut combined = Vec::with_capacity(combined_len);
        combined.extend_from_slice(&prefix);
        combined.extend_from_slice(&tail);
        Bytes::from(combined)
    };

    Ok(RawParquetFooter {
        reservation,
        file_len,
        file_version,
        footer_start,
        raw_footer,
        tail,
    })
}
