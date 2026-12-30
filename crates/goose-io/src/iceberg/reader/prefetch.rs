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

//! Fetch manifests and Parquet footers for the files that survive pruning.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;

use crate::IoError;
use crate::iceberg::manifest::fetch_snapshot_manifest_bytes_async;
use crate::iceberg::manifest::parse_snapshot_manifest_bytes_with_schemas;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::reader::CachedIcebergFooter;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::ParsedManifest;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::goose_file::GooseDataFile;
use crate::object_store::meta_pipeline::metadata_decode_threads;
use crate::object_store::meta_pipeline::run_staged_interleaved_pipeline;
use crate::parquet_reader::metadata::PARQUET_FOOTER_PREFETCH_BYTES;
use crate::parquet_reader::metadata::RawParquetFooter;
use crate::parquet_reader::metadata::decode_parquet_footer_metadata;
use crate::parquet_reader::metadata::fetch_parquet_footer_bytes;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;

impl IcebergTableSource {
    /// Runs zero-barrier staged async fetch + parallel CPU decoding across
    /// Stage 1 (Iceberg data & lazily triggered delete manifests) and Stage 2
    /// (surviving data file Parquet footers), populating `manifest_cache` and
    /// `footer_cache` while keeping downstream deterministic planning exact.
    ///
    /// Returns the `.goose` data files it opened or found open, so they stay reachable while
    /// the caller plans the scan.
    pub(crate) fn prefetch_staged_manifests_and_footers(
        &self,
        zone_filters: &[Expr],
        has_empty_rf: bool,
        include_delete_manifests: bool,
        include_footers: bool,
        owned: Option<&HashSet<String>>,
        scan_opts: &ObjectStoreScanOptions,
    ) -> exn::Result<Vec<Arc<GooseDataFile>>, IoError> {
        if has_empty_rf {
            return Ok(Vec::new());
        }

        let mut surviving_data_manifests: Vec<usize> = Vec::new();
        for &m_idx in &self.data_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if self.can_prune_data_manifest(manifest, zone_filters) {
                continue;
            }
            surviving_data_manifests.push(m_idx);
        }

        let mut uncached_data_manifests: Vec<(usize, String, Option<usize>)> = Vec::new();
        let mut cached_data_manifests: Vec<Arc<ParsedManifest>> = Vec::new();
        {
            let guard = self.manifest_cache.read();
            for m_idx in surviving_data_manifests {
                if let Some(parsed) = guard.get(&m_idx) {
                    cached_data_manifests.push(Arc::clone(parsed));
                } else {
                    let manifest = &self.manifest_list[m_idx];
                    let m_key = self.resolve_checked_location(&manifest.manifest_path)?;
                    uncached_data_manifests.push((
                        m_idx,
                        m_key,
                        self.manifest_expected_bytes(m_idx),
                    ));
                }
            }
        }

        let mut uncached_delete_manifests: Vec<(usize, String, Option<usize>)> = Vec::new();
        if include_delete_manifests && !self.delete_manifest_indices.is_empty() {
            let guard = self.manifest_cache.read();
            for &m_idx in &self.delete_manifest_indices {
                let manifest = &self.manifest_list[m_idx];
                if self.can_prune_manifest(manifest, zone_filters) {
                    continue;
                }
                if !guard.contains_key(&m_idx) {
                    let m_key = self.resolve_checked_location(&manifest.manifest_path)?;
                    uncached_delete_manifests.push((
                        m_idx,
                        m_key,
                        self.manifest_expected_bytes(m_idx),
                    ));
                }
            }
        }

        let mut queued: HashSet<String> = self
            .footer_cache
            .read()
            .live()
            .map(|(key, _)| key.clone())
            .collect();
        let mut open_goose_files = Vec::new();
        for (key, file) in self.goose_cache.read().live() {
            queued.insert(key.clone());
            open_goose_files.push(file);
        }
        let goose_files = parking_lot::Mutex::new(open_goose_files);
        let queued_footers: parking_lot::Mutex<HashSet<String>> = parking_lot::Mutex::new(queued);
        // `(resolved_key, known_len, is_goose)` of each surviving data file this scan owns
        // whose footer or `.goose` catalog is not cached yet.
        let footer_of =
            |tracked: &TrackedFile| -> exn::Result<Option<(String, Option<u64>, bool)>, IoError> {
                if owned.is_some_and(|owned| !owned.contains(&tracked.file.file_path)) {
                    return Ok(None);
                }
                let resolved_key = self.resolve_checked_location(&tracked.file.file_path)?;
                let known_len = (tracked.file.file_size_in_bytes > 0)
                    .then_some(tracked.file.file_size_in_bytes as u64);
                let is_goose = IcebergDataFormat::of_manifest(&tracked.file.file_format)
                    == Some(IcebergDataFormat::Goose);
                Ok(queued_footers
                    .lock()
                    .insert(resolved_key.clone())
                    .then_some((resolved_key, known_len, is_goose)))
            };
        let mut initial_footers: Vec<(String, Option<u64>, bool)> = Vec::new();
        let mut any_surviving_data = false;

        for parsed in &cached_data_manifests {
            for (tracked, _) in &parsed.data {
                if self.is_data_file_pruned(tracked, zone_filters) {
                    continue;
                }
                any_surviving_data = true;
                if include_footers && let Some(entry) = footer_of(tracked)? {
                    initial_footers.push(entry);
                }
            }
        }

        if let Some(ref store) = self.store {
            let width = match scan_opts.mode {
                ObjectStoreScanMode::NaiveSerial => 1,
                _ => scan_opts.io_concurrency.max(1),
            };
            if width <= 1 {
                return Ok(goose_files.into_inner());
            }

            enum StageJob {
                Manifest {
                    idx: usize,
                    key: String,
                    expected_bytes: Option<usize>,
                    is_data: bool,
                },
                Footer {
                    resolved_key: String,
                    known_len: Option<u64>,
                },
                GooseTail {
                    resolved_key: String,
                    len: u64,
                },
            }

            enum StageRaw {
                Manifest(bytes::Bytes),
                Footer(RawParquetFooter),
                GooseTail(bytes::Bytes),
            }

            // A `.goose` catalog prefetch needs the manifest length to place its tail read;
            // without one, planning opens the file lazily.
            let footer_job =
                |(resolved_key, known_len, is_goose): (String, Option<u64>, bool)| match (
                    is_goose, known_len,
                ) {
                    (false, _) => Some(StageJob::Footer {
                        resolved_key,
                        known_len,
                    }),
                    (true, Some(len)) => Some(StageJob::GooseTail { resolved_key, len }),
                    (true, None) => None,
                };

            let pending_delete_manifests: parking_lot::Mutex<Vec<(usize, String, Option<usize>)>> =
                parking_lot::Mutex::new(if any_surviving_data {
                    Vec::new()
                } else {
                    uncached_delete_manifests.clone()
                });

            let mut initial_high: Vec<StageJob> = uncached_data_manifests
                .into_iter()
                .map(|(idx, key, expected_bytes)| StageJob::Manifest {
                    idx,
                    key,
                    expected_bytes,
                    is_data: true,
                })
                .collect();
            if any_surviving_data {
                initial_high.extend(uncached_delete_manifests.into_iter().map(
                    |(idx, key, expected_bytes)| StageJob::Manifest {
                        idx,
                        key,
                        expected_bytes,
                        is_data: false,
                    },
                ));
            }
            let initial_low: Vec<StageJob> =
                initial_footers.into_iter().filter_map(footer_job).collect();

            if initial_high.len() + initial_low.len() <= 1 && initial_high.is_empty() {
                return Ok(goose_files.into_inner());
            }

            let memory = goose_vector::ContainerMemory::current();
            let capacity = scan_opts.effective_max_prefetch_bytes(memory.as_ref());
            let budget = Arc::new(asyncband::semaphore::Semaphore::new(capacity));
            let io = Arc::clone(&self.io);

            let fetch_ctx = (
                Arc::clone(store),
                budget,
                io,
                capacity,
                goose_vector::eval_memory::ReadBudget::current(),
            );
            run_staged_interleaved_pipeline(
                fetch_ctx,
                initial_high,
                initial_low,
                width,
                |(store, budget, io, capacity, memory), job| {
                    let capacity = *capacity;
                    Box::pin(async move {
                        match job {
                            StageJob::Manifest {
                                key,
                                expected_bytes,
                                ..
                            } => {
                                let bytes = fetch_snapshot_manifest_bytes_async(
                                    store,
                                    key,
                                    *expected_bytes,
                                )
                                .await?;
                                Ok(StageRaw::Manifest(bytes))
                            }
                            StageJob::Footer {
                                resolved_key,
                                known_len,
                            } => {
                                let estimated_bytes = known_len
                                    .unwrap_or(PARQUET_FOOTER_PREFETCH_BYTES)
                                    .min(PARQUET_FOOTER_PREFETCH_BYTES);
                                let raw = io
                                    .read(
                                        store.as_ref(),
                                        estimated_bytes,
                                        fetch_parquet_footer_bytes(
                                            memory,
                                            store,
                                            resolved_key,
                                            false,
                                            *known_len,
                                            Some((budget.as_ref(), capacity)),
                                        ),
                                    )
                                    .await?;
                                Ok(StageRaw::Footer(raw))
                            }
                            StageJob::GooseTail { resolved_key, len } => {
                                let (start, size) =
                                    crate::goose_db::GooseFile::remote_tail_range(*len);
                                // Catalog tails share the discovery byte window with footers.
                                let _permit = budget.acquire(size.clamp(1, capacity)).await;
                                let tail = io
                                    .read(
                                        store.as_ref(),
                                        size as u64,
                                        store.get_with_hint(
                                            resolved_key,
                                            start,
                                            size,
                                            crate::CacheHint::HotMetadata,
                                        ),
                                    )
                                    .await?;
                                Ok(StageRaw::GooseTail(tail))
                            }
                        }
                    })
                },
                |job, raw, enqueue_low| match (job, raw) {
                    (
                        StageJob::Manifest {
                            idx,
                            key,
                            expected_bytes,
                            is_data,
                        },
                        StageRaw::Manifest(bytes),
                    ) => {
                        let manifest = &self.manifest_list[idx];
                        let entries = parse_snapshot_manifest_bytes_with_schemas(
                            bytes.as_ref(),
                            &key,
                            manifest,
                            expected_bytes.is_some(),
                            &self.all_schemas,
                        )?;
                        let parsed = self.build_parsed_manifest(idx, entries)?;
                        if is_data {
                            let mut manifest_had_surviving = false;
                            for (tracked, _) in &parsed.data {
                                if self.is_data_file_pruned(tracked, zone_filters) {
                                    continue;
                                }
                                manifest_had_surviving = true;
                                if include_footers
                                    && let Some(job) = footer_of(tracked)?.and_then(footer_job)
                                {
                                    enqueue_low(job);
                                }
                            }
                            if manifest_had_surviving {
                                let delete_jobs =
                                    std::mem::take(&mut *pending_delete_manifests.lock());
                                for (d_idx, d_key, d_expected) in delete_jobs {
                                    enqueue_low(StageJob::Manifest {
                                        idx: d_idx,
                                        key: d_key,
                                        expected_bytes: d_expected,
                                        is_data: false,
                                    });
                                }
                            }
                        }
                        Ok(())
                    }
                    (
                        StageJob::Footer {
                            resolved_key,
                            known_len,
                        },
                        StageRaw::Footer(raw),
                    ) => {
                        let (file_len, metadata, raw_footer, tail) =
                            decode_parquet_footer_metadata(&resolved_key, known_len, raw)?;
                        let footer = Arc::new(CachedIcebergFooter::remote(
                            file_len, metadata, raw_footer, tail,
                        )?);
                        let _ = self.store_cached_footer(resolved_key, footer);
                        Ok(())
                    }
                    (StageJob::GooseTail { resolved_key, len }, StageRaw::GooseTail(tail)) => {
                        let opened = crate::goose_db::GooseFile::open_remote_with_len(
                            &resolved_key,
                            Arc::clone(store),
                            len,
                            Some(tail),
                        )?;
                        let file = Arc::new(GooseDataFile::open(&opened, &self.object_store_opts)?);
                        goose_files
                            .lock()
                            .push(self.store_goose_file(resolved_key, file));
                        Ok(())
                    }
                    _ => unreachable!("mismatched staged job and raw payload"),
                },
            )?;
            return Ok(goose_files.into_inner());
        }

        // Local filesystem path: parallelize manifest parsing and footer opens across CPU threads.
        if uncached_data_manifests.len() >= 4 {
            let workers = metadata_decode_threads(uncached_data_manifests.len());
            crate::parquet_reader::metadata::try_map(
                &uncached_data_manifests,
                workers,
                || (),
                |&(m_idx, _, expected), _| self.load_manifest(m_idx, expected).map(|_| ()),
            )?;
        }

        if include_footers {
            let mut local_footers = initial_footers;
            let guard = self.manifest_cache.read();
            for &(m_idx, _, _) in &uncached_data_manifests {
                if let Some(parsed) = guard.get(&m_idx) {
                    for (tracked, _) in &parsed.data {
                        if self.is_data_file_pruned(tracked, zone_filters) {
                            continue;
                        }
                        if let Some(entry) = footer_of(tracked)? {
                            local_footers.push(entry);
                        }
                    }
                }
            }
            drop(guard);

            if local_footers.len() >= 8 {
                let workers = metadata_decode_threads(local_footers.len());
                let loaded = crate::parquet_reader::metadata::try_map(
                    &local_footers,
                    workers,
                    || (),
                    |(resolved_key, known_len, is_goose), _| {
                        if *is_goose {
                            self.load_goose_cached(resolved_key, *known_len).map(Some)
                        } else {
                            self.load_footer_cached(resolved_key, None).map(|_| None)
                        }
                    },
                )?;
                goose_files.lock().extend(loaded.into_iter().flatten());
            }
        }

        Ok(goose_files.into_inner())
    }
}

/// A scan driver's `io_uring` reads of an Iceberg table's local data files. Parquet splits and
/// the stored split of every `.goose` split, adapted or not, read through the driver's ring.
/// Parquet splits that adapt an evolved schema read through the table source.
pub(crate) struct IcebergLocalPrefetcher {
    pub(crate) driver: crate::local_scan::LocalUringDriver,
}

impl goose_vector::LocalScanPrefetcher for IcebergLocalPrefetcher {
    fn prefetch(
        &mut self,
        morsel: &crate::table_source::IoMorsel,
        budget_bytes: usize,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        if let Some(goose) =
            morsel.downcast_custom::<crate::iceberg::reader::goose_file::IcebergGooseMorsel>()
        {
            return crate::goose_db::prefetch_goose_morsel(
                &self.driver,
                &goose.inner,
                budget_bytes,
            );
        }
        if morsel
            .downcast_custom::<crate::iceberg::reader::IcebergAdaptedMorsel>()
            .is_some()
        {
            return None;
        }
        crate::parquet_reader::prefetch_parquet_morsel(&self.driver, morsel, budget_bytes)
    }

    fn open_morsel_cursor(
        &mut self,
        _source: &dyn crate::table_source::TableSource,
        morsel: &crate::table_source::IoMorsel,
        handle: &mut Option<Box<dyn std::any::Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        if let Some(goose) =
            morsel.downcast_custom::<crate::iceberg::reader::goose_file::IcebergGooseMorsel>()
        {
            let inner = crate::goose_db::open_goose_morsel_cursor_with_driver(
                &self.driver,
                &goose.inner,
                handle,
                batch_size,
                max_window_bytes,
            )?;
            return Ok(crate::iceberg::reader::goose_file::wrap_adapted_goose_cursor(goose, inner));
        }
        if let Some(adapted) =
            morsel.downcast_custom::<crate::iceberg::reader::IcebergAdaptedMorsel>()
        {
            return Ok(Some(Box::new(
                crate::iceberg::reader::morsel::AdaptedIcebergCursor::new(
                    adapted,
                    batch_size,
                    max_window_bytes,
                ),
            )));
        }
        crate::parquet_reader::open_parquet_morsel_cursor(
            &self.driver,
            morsel,
            handle,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &mut self,
        source: &dyn crate::table_source::TableSource,
        morsel: &crate::table_source::IoMorsel,
        handle: Option<Box<dyn std::any::Any + Send>>,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(goose_vector::RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let mut handle = handle;
        let result = if let Some(goose) =
            morsel.downcast_custom::<crate::iceberg::reader::goose_file::IcebergGooseMorsel>()
        {
            crate::iceberg::reader::goose_file::stream_goose_morsel_with_driver(
                &self.driver,
                goose,
                &mut handle,
                batch_size,
                max_window_bytes,
                on_batch,
            )
        } else if morsel
            .downcast_custom::<crate::iceberg::reader::IcebergAdaptedMorsel>()
            .is_some()
        {
            source.read_morsel_streaming(morsel, batch_size, max_window_bytes, on_batch)
        } else {
            crate::parquet_reader::read_parquet_morsel_streaming(
                &self.driver,
                morsel,
                handle.take(),
                batch_size,
                max_window_bytes,
                on_batch,
            )
        };
        // A split that reads nothing leaves its prefetched ranges unconsumed.
        if let Some(handle) = handle {
            self.driver.discard_handle(handle);
        }
        result
    }

    fn discard(&mut self, handle: Box<dyn std::any::Any + Send>) {
        self.driver.discard_handle(handle);
    }
}
