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

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use goose_lakehouse::discover_parquet_files;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::catalog::Registration;
use crate::catalog::TableRecord;

impl ControlPlane {
    pub(crate) fn refresh_query_sources(&self, sql: &str) -> exn::Result<(), ControlError> {
        // Mounted catalog tables follow their catalog pointers from the first use in each
        // statement, including in DESCRIBE, EXPLAIN, view bodies and binds that fail.
        self.catalog.read_session().begin_statement();
        let names = self.query_source_names(sql);
        if names.is_empty() {
            return Ok(());
        }
        // Stage new readers lock-free so concurrent read-only queries never serialize
        // on an exclusive upgradable lock when no files or snapshots changed.
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let tables: Arc<Vec<TableRecord>> = Arc::new(
            names
                .iter()
                .filter_map(|name| self.catalog.get_table(name))
                .collect(),
        );
        // Local probes cost less than handing them to another thread.
        let remote = tables
            .iter()
            .filter(|table| goose_io::is_remote_uri(&table.location))
            .count();
        let refreshed = {
            let staged = staged.clone();
            let tables = Arc::clone(&tables);
            refresh_tables(&self.global, tables.len(), remote, move |index, probes| {
                let previous = &tables[index];
                let fresh = staged.refresh_source(previous, Some(probes))?;
                let record = fresh.as_ref().unwrap_or(previous);
                let credentials = record.storage_credentials();
                if !credentials.is_empty() {
                    credentials
                        .lookup_location_now(&record.location)
                        .map_err(ControlError::from_io)?;
                }
                Ok(fresh)
            })?
        };
        let changed: Vec<(String, String, TableRecord)> = tables
            .iter()
            .zip(refreshed)
            .filter_map(|(previous, fresh)| {
                Some((
                    previous.location.clone(),
                    previous.fingerprint_revision(),
                    fresh?,
                ))
            })
            .collect();
        if !changed.is_empty() {
            let _write = self.catalog_update.write();
            let mut to_import = Vec::new();
            for (expected_loc, expected_rev, r) in changed {
                let Some(current) = self.catalog.get_table(&r.name) else {
                    continue;
                };
                if current.location == expected_loc
                    && current.fingerprint_revision() == expected_rev
                {
                    to_import.push(r);
                }
            }
            if !to_import.is_empty() {
                self.catalog.install_refreshed_sources(&staged, to_import);
            }
        }
        Ok(())
    }
}

/// Tables one statement refreshes at once. This is the lowest
/// [`stamp_probe_concurrency_for_host`], so every table in progress can hold a probe permit.
const MAX_CONCURRENT_TABLES: usize = 16;

/// Helper threads that all statements on a host occupy at once. A statement that finds none
/// free refreshes its tables on its own thread.
const MAX_REFRESH_HELPERS: usize = 64;

impl goose_ir::runtime::Service for RefreshHelpers {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.refresh_helpers;
}

struct RefreshHelpers(Arc<Semaphore>);

fn probe_limit(host: &goose_ir::GlobalContext) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(stamp_probe_concurrency_for_host(host)))
}

/// Release the listing permit before probing versions, which take their own permits.
fn listing_permit(
    host: &Arc<goose_ir::GlobalContext>,
    limit: &Arc<Semaphore>,
) -> OwnedSemaphorePermit {
    match limit.clone().try_acquire_owned(1) {
        Some(permit) => permit,
        None => goose_io::run_io_on(host, limit.clone().acquire_owned(1)),
    }
}

struct Progress<T> {
    next: usize,
    running: usize,
    stopped: bool,
    outcomes: Vec<Option<std::thread::Result<exn::Result<T, ControlError>>>>,
}

struct RefreshPass<T, F> {
    refresh: F,
    probes: Arc<Semaphore>,
    progress: Mutex<Progress<T>>,
    settled: Condvar,
}

impl<T, F: Fn(usize, &Arc<Semaphore>) -> exn::Result<T, ControlError>> RefreshPass<T, F> {
    /// Refreshes unclaimed tables until none remain or one fails.
    fn run(&self) {
        loop {
            let index = {
                let mut progress = self.progress.lock();
                if progress.stopped || progress.next == progress.outcomes.len() {
                    return;
                }
                progress.next += 1;
                progress.running += 1;
                progress.next - 1
            };
            let outcome = catch_unwind(AssertUnwindSafe(|| (self.refresh)(index, &self.probes)));
            let mut progress = self.progress.lock();
            progress.stopped |= !matches!(outcome, Ok(Ok(_)));
            progress.outcomes[index] = Some(outcome);
            progress.running -= 1;
            if progress.running == 0 {
                self.settled.notify_all();
            }
        }
    }
}

/// Runs `refresh` for the tables `0..count` on up to `workers` threads, including the calling
/// one, and returns the results in table order. The listings and version probes of all tables
/// share one limit of [`stamp_probe_concurrency_for_host`].
///
/// After a failure no further table starts. Tables start in order, so the error returned is
/// that of the first failing table however the threads interleave.
pub fn refresh_tables<T: Send + 'static>(
    host: &Arc<goose_ir::GlobalContext>,
    count: usize,
    workers: usize,
    refresh: impl Fn(usize, &Arc<Semaphore>) -> exn::Result<T, ControlError> + Send + Sync + 'static,
) -> exn::Result<Vec<T>, ControlError> {
    let pass = Arc::new(RefreshPass {
        refresh,
        probes: probe_limit(host),
        progress: Mutex::new(Progress {
            next: 0,
            running: 0,
            stopped: false,
            outcomes: (0..count).map(|_| None).collect(),
        }),
        settled: Condvar::new(),
    });
    // The calling thread drains the tables itself when helpers start late or not at all, so a
    // busy blocking pool delays the refresh without stalling it.
    let helpers = workers.min(count).min(MAX_CONCURRENT_TABLES);
    if helpers > 1 && tokio::runtime::Handle::try_current().is_ok() {
        let slots = host
            .extension_or_init(|_| RefreshHelpers(Arc::new(Semaphore::new(MAX_REFRESH_HELPERS))));
        let deadline = goose_vector::QueryDeadline::current();
        let budget = goose_vector::ScanByteBudget::current();
        for _ in 1..helpers {
            let Some(slot) = Arc::clone(&slots.0).try_acquire_owned(1) else {
                break;
            };
            let pass = Arc::clone(&pass);
            let budget = budget.clone();
            drop(crate::spawn_blocking(host, move || {
                let _slot = slot;
                let _deadline = deadline.enter();
                let _budget = budget.enter();
                pass.run();
            }));
        }
    }
    pass.run();
    let outcomes = {
        let mut progress = pass.progress.lock();
        while progress.running != 0 {
            pass.settled.wait(&mut progress);
        }
        // A helper that starts after this point finds no table to claim.
        progress.next = 0;
        std::mem::take(&mut progress.outcomes)
    };
    let mut refreshed = Vec::with_capacity(count);
    for outcome in outcomes {
        match outcome.expect("tables settle in order up to the first failure") {
            Ok(result) => refreshed.push(result?),
            Err(panic) => resume_unwind(panic),
        }
    }
    Ok(refreshed)
}

pub(crate) use goose_session::context::FileStamp;

pub fn file_stamp(path: PathBuf) -> exn::Result<(String, u64, u64), ControlError> {
    let (len, version) =
        goose_io::object_store::file_version(&path).map_err(ControlError::from_io)?;
    Ok((path.to_string_lossy().into_owned(), len, version))
}
pub(crate) fn metadata_stamp(location: &Path) -> exn::Result<(String, u64, u64), ControlError> {
    let path = if location.is_dir() {
        goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version(
            &location.join("metadata"),
        )
        .map_err(ControlError::from_io)?
        .1
    } else {
        location.to_owned()
    };
    file_stamp(path)
}
pub(crate) fn metadata_stamp_location(
    host: &Arc<goose_ir::GlobalContext>,
    probes: Option<&Arc<Semaphore>>,
    location: &str,
    store: Option<&Arc<dyn goose_io::ObjectStore>>,
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<(String, u64, u64)>, ControlError> {
    if goose_io::is_remote_uri(location) {
        let _permit = probes.map(|limit| listing_permit(host, limit));
        let meta_key = if location.trim_end_matches('/').ends_with(".json") {
            location.to_owned()
        } else {
            let od = goose_io::OpenDalObjectStore::from_uri_for_host(
                Arc::clone(host),
                location,
                credentials.clone(),
            )
            .map_err(ControlError::from_io)?;
            let Some((_, uri, _)) =
                goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store(
                    &od, location,
                )
                .map_err(ControlError::from_io)?
            else {
                return Ok(None);
            };
            uri
        };
        let st = match store {
            Some(s) => Arc::clone(s),
            None => goose_io::open_store_for_location_for_host(
                Arc::clone(host),
                &meta_key,
                credentials.clone(),
            )
            .map_err(ControlError::from_io)?,
        };
        let ver = {
            let meta_key_ref = meta_key.clone();
            goose_io::run_io_on(host, async move { st.version(&meta_key_ref).await })
                .map_err(ControlError::from_io)?
        };
        return Ok(ver.map(|(len, v)| (meta_key, len, v)));
    }
    let path = goose_io::local_path_from_location(location).map_err(ControlError::from_io)?;
    metadata_stamp(&path).map(Some)
}
pub(crate) fn parquet_paths(roots: &[PathBuf]) -> exn::Result<Vec<PathBuf>, ControlError> {
    let mut files = Vec::new();
    for path in roots {
        if path.is_dir() {
            files.extend(discover_parquet_files(path).map_err(ControlError::from_io)?)
        } else {
            files.push(path.clone())
        }
    }
    Ok(files)
}
pub(crate) fn parquet_stamps(
    paths: &[PathBuf],
) -> exn::Result<Vec<(String, u64, u64)>, ControlError> {
    let mut files = paths
        .iter()
        .cloned()
        .map(file_stamp)
        .collect::<Result<Vec<_>, _>>()?;
    files.sort();
    Ok(files)
}
/// Listings and version probes a refresh keeps in flight at once across all of its tables,
/// derived from `HostIoScheduler::object_capacity()`.
pub fn stamp_probe_concurrency_for_host(host: &goose_ir::GlobalContext) -> usize {
    (goose_vector::io_scheduler::HostIoScheduler::current_for_host(host).object_capacity() / 2)
        .clamp(16, 128)
}

type ObjectVersion = exn::Result<Option<(u64, u64)>, goose_io::IoError>;

pub(crate) fn parquet_location_stamps(
    host: &Arc<goose_ir::GlobalContext>,
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    parquet_stamps_with_limit(host, None, locations, credentials)
}

pub(crate) fn parquet_stamps_with_limit(
    host: &Arc<goose_ir::GlobalContext>,
    probes: Option<&Arc<Semaphore>>,
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    location_stamps_with_limit(host, probes, locations, |first| {
        goose_io::open_store_for_location_for_host(Arc::clone(host), first, credentials.clone())
            .map_err(ControlError::from_io)
    })
}

/// Stamps `locations` in sorted order, or `None` when a remote object has no version. The
/// remote objects are read through one store, opened for the first of them.
pub fn location_stamps(
    host: &Arc<goose_ir::GlobalContext>,
    locations: &[String],
    open_store: impl FnOnce(&str) -> exn::Result<Arc<dyn goose_io::ObjectStore>, ControlError>,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    location_stamps_with_limit(host, None, locations, open_store)
}

pub fn location_stamps_with_limit(
    host: &Arc<goose_ir::GlobalContext>,
    probes: Option<&Arc<Semaphore>>,
    locations: &[String],
    open_store: impl FnOnce(&str) -> exn::Result<Arc<dyn goose_io::ObjectStore>, ControlError>,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    let remote: Vec<String> = locations
        .iter()
        .filter(|loc| goose_io::is_remote_uri(loc))
        .cloned()
        .collect();
    let versions = match remote.first() {
        Some(first) => object_versions(
            host,
            probes.cloned().unwrap_or_else(|| probe_limit(host)),
            open_store(first)?,
            remote,
        ),
        None => Vec::new(),
    };
    let mut versions = versions.into_iter();
    let mut out = Vec::with_capacity(locations.len());
    for loc in locations {
        if goose_io::is_remote_uri(loc) {
            let version = versions.next().expect("one version per remote location");
            let Some((len, ver)) = version.map_err(ControlError::from_io)? else {
                // Reopen unversioned objects on the next refresh.
                return Ok(None);
            };
            out.push((loc.clone(), len, ver));
        } else {
            let path = goose_io::local_path_from_location(loc).map_err(ControlError::from_io)?;
            out.push(file_stamp(path)?);
        }
    }
    out.sort();
    Ok(Some(out))
}

/// Probes the versions of `locations` in one I/O call and returns them in order. Each probe
/// holds a permit of [`probe_limit`], so a dataset of many files waits for a few round trips
/// instead of one per file and tables refreshed together stay within one limit.
fn object_versions(
    host: &Arc<goose_ir::GlobalContext>,
    limit: Arc<Semaphore>,
    store: Arc<dyn goose_io::ObjectStore>,
    locations: Vec<String>,
) -> Vec<ObjectVersion> {
    let window = stamp_probe_concurrency_for_host(host);
    goose_io::run_io_on(host, async move {
        let (store, limit) = (&store, &limit);
        let mut waiting = locations.iter().enumerate().map(|(index, location)| {
            let probe: goose_io::BoxFuture<'_, ObjectVersion> = Box::pin(async move {
                let _permit = limit.acquire(1).await;
                store.version(location).await
            });
            (index, probe)
        });
        let mut done: Vec<Option<ObjectVersion>> = locations.iter().map(|_| None).collect();
        // Probes beyond the window would only queue for permits.
        let mut probes: Vec<_> = waiting.by_ref().take(window).collect();
        std::future::poll_fn(|cx| {
            let mut at = 0;
            while at < probes.len() {
                let (index, probe) = &mut probes[at];
                let std::task::Poll::Ready(version) = probe.as_mut().poll(cx) else {
                    at += 1;
                    continue;
                };
                done[*index] = Some(version);
                // Poll the replacement in this pass so that its waker is registered.
                match waiting.next() {
                    Some(next) => probes[at] = next,
                    None => drop(probes.swap_remove(at)),
                }
            }
            if probes.is_empty() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        done.into_iter()
            .map(|version| version.expect("settled probe"))
            .collect()
    })
}

#[derive(Default)]
pub(crate) struct StorageChanges {
    pub records: Vec<TableRecord>,
    pub removed: Vec<String>,
}

impl ControlCatalog {
    // Native readers pin a catalog generation. Reopen only the registrations
    // at the committed path, each with its own physical name and credentials.
    pub(crate) fn refresh_goose_readers(
        &self,
        staged: &Self,
        affected: impl Fn(&str) -> bool,
        replaced: Option<&str>,
    ) -> exn::Result<StorageChanges, ControlError> {
        let readers = {
            let state = self.read_state();
            state
                .session
                .catalog()
                .iter()
                .filter_map(|(name, source)| {
                    if !matches!(
                        source.storage(),
                        goose_vector::source::TableStorage::Goose(_)
                    ) {
                        return None;
                    }
                    let location = state.session.registered_table_location(name)?;
                    if replaced == Some(name) || !affected(location) {
                        return None;
                    }
                    let record = state.table_record(name)?;
                    let Registration::Goose { credentials } = record.registration else {
                        return None;
                    };
                    Some((name.clone(), location.to_owned(), credentials))
                })
                .collect::<Vec<_>>()
        };
        let mut changes = StorageChanges::default();
        for (name, location, credentials) in readers {
            match staged.register_goose_table(name.clone(), &location, credentials) {
                Ok(record) => changes.records.push(record),
                Err(error) if error.code == goose_ir::ErrorCode::TableNotFound => {
                    changes.removed.push(name)
                }
                Err(error) => return Err(error),
            }
        }
        Ok(changes)
    }

    // Re-open a registered source when the backing files or catalog pointer move.
    pub(crate) fn refresh_source(
        &self,
        r: &TableRecord,
        probes: Option<&Arc<Semaphore>>,
    ) -> exn::Result<Option<TableRecord>, ControlError> {
        match &r.registration {
            Registration::Other
            | Registration::Goose { .. }
            | Registration::Text { .. }
            | Registration::Custom { .. } => Ok(None),
            Registration::Parquet {
                roots,
                files,
                credentials,
            } => {
                if roots
                    .iter()
                    .any(|loc| goose_io::is_remote_uri(loc) || goose_io::contains_glob(loc))
                {
                    let host = Arc::clone(self.read_session().global_context());
                    let expanded = {
                        let _permit = probes.map(|limit| listing_permit(&host, limit));
                        goose_io::expand_parquet_locations(roots, credentials)
                            .map_err(ControlError::from_io)?
                    };
                    let current = parquet_stamps_with_limit(&host, probes, &expanded, credentials)?;
                    if current.is_some() && current == *files {
                        return Ok(None);
                    }
                    return self
                        .register_parquet_locations_with_options(
                            r.name.clone(),
                            roots.clone(),
                            credentials.clone(),
                            r.sink_options.clone(),
                            probes,
                        )
                        .map(Some);
                }
                let root_paths: Vec<PathBuf> = roots
                    .iter()
                    .map(|loc| goose_io::local_path_from_location(loc))
                    .collect::<exn::Result<Vec<_>, _>>()
                    .map_err(ControlError::from_io)?;
                let paths = parquet_paths(&root_paths)?;
                let current = Some(parquet_stamps(&paths)?);
                if current == *files {
                    return Ok(None);
                }
                self.open_parquet(
                    r.name.clone(),
                    goose_io::local_path_from_location(&r.location)
                        .map_err(ControlError::from_io)?,
                    paths,
                    r.partition_by.clone(),
                    root_paths,
                    r.sink_options.clone(),
                )
                .map(Some)
            }
            Registration::Iceberg {
                pinned: Some(_), ..
            } => Ok(None),
            Registration::Iceberg {
                pinned: None,
                metadata,
                credentials,
            } => {
                let host = Arc::clone(self.read_session().global_context());
                let probe_store = if goose_io::is_remote_uri(&r.location) {
                    Some(
                        goose_io::open_store_for_location_for_host(
                            Arc::clone(&host),
                            &r.location,
                            credentials.clone(),
                        )
                        .map_err(ControlError::from_io)?,
                    )
                } else {
                    None
                };
                let current_stamp = metadata_stamp_location(
                    &host,
                    probes,
                    &r.location,
                    probe_store.as_ref(),
                    credentials,
                )?;
                if current_stamp.is_some() && current_stamp == *metadata {
                    return Ok(None);
                }
                self.register_iceberg_with_limit(
                    &r.name,
                    &r.location,
                    None,
                    credentials.clone(),
                    probes,
                )
                .map(Some)
            }
        }
    }
}
