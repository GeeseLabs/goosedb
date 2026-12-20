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

use goose_io::discover_parquet_files;

use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::catalog::Registration;
use crate::catalog::TableRecord;

impl ControlPlane {
    pub(super) fn refresh_query_sources(&self, sql: &str) -> exn::Result<(), ControlError> {
        let names = self.query_source_names(sql);
        if names.is_empty() {
            return Ok(());
        }
        // Stage new readers lock-free so concurrent read-only queries never serialize
        // on an exclusive upgradable lock when no files or snapshots changed.
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let mut changed: Vec<(String, String, crate::catalog::TableRecord)> = Vec::new();
        for n in names {
            let Some(previous) = self.catalog.get_table(&n) else {
                // A mounted catalog table is opened on first use and follows its catalog
                // pointer from then on.
                self.catalog
                    .read_session()
                    .revalidate_mounted_source(&n)
                    .map_err(ControlError::from_io)?;
                continue;
            };
            let fresh = staged.refresh_source(&previous)?;
            let record = fresh.as_ref().unwrap_or(&previous);
            let credentials = record.storage_credentials();
            if !credentials.is_empty() {
                credentials
                    .lookup_location_now(&record.location)
                    .map_err(ControlError::from_io)?;
            }
            if let Some(r) = fresh {
                changed.push((
                    previous.location.clone(),
                    previous.fingerprint_revision(),
                    r,
                ));
            }
        }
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

pub(crate) type FileStamp = (String, u64, u64);

pub fn file_stamp(path: PathBuf) -> exn::Result<(String, u64, u64), ControlError> {
    let (len, version) = goose_io::caching::file_version(&path).map_err(ControlError::from_io)?;
    Ok((path.to_string_lossy().into_owned(), len, version))
}
pub(crate) fn metadata_stamp(location: &Path) -> exn::Result<(String, u64, u64), ControlError> {
    let path = if location.is_dir() {
        goose_io::iceberg::metadata::find_latest_metadata_file_with_version(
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
    location: &str,
    store: Option<&Arc<dyn goose_io::ObjectStore>>,
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<(String, u64, u64)>, ControlError> {
    if goose_io::is_remote_uri(location) {
        let meta_key = if location.trim_end_matches('/').ends_with(".json") {
            location.to_owned()
        } else {
            let od = goose_io::OpenDalObjectStore::from_uri(location, credentials.clone())
                .map_err(ControlError::from_io)?;
            let Some((_, uri, _)) =
                goose_io::iceberg::metadata::find_latest_metadata_location_in_store(&od, location)
                    .map_err(ControlError::from_io)?
            else {
                return Ok(None);
            };
            uri
        };
        let st = match store {
            Some(s) => Arc::clone(s),
            None => goose_io::open_store_for_location(&meta_key, credentials.clone())
                .map_err(ControlError::from_io)?,
        };
        let ver = {
            let meta_key_ref = meta_key.clone();
            goose_io::run_io(async move { st.version(&meta_key_ref).await })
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
/// Version probes a refresh keeps in flight at once, derived from
/// `HostIoScheduler::object_capacity()`.
pub fn stamp_probe_concurrency() -> usize {
    (goose_vector::io_scheduler::HostIoScheduler::current().object_capacity() / 2).clamp(16, 128)
}

type ObjectVersion = exn::Result<Option<(u64, u64)>, goose_io::IoError>;

pub(crate) fn parquet_location_stamps(
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    location_stamps(locations, |first| {
        goose_io::open_store_for_location(first, credentials.clone()).map_err(ControlError::from_io)
    })
}

/// Stamps `locations` in sorted order, or `None` when a remote object has no version. The
/// remote objects are read through one store, opened for the first of them.
pub fn location_stamps(
    locations: &[String],
    open_store: impl FnOnce(&str) -> exn::Result<Arc<dyn goose_io::ObjectStore>, ControlError>,
) -> exn::Result<Option<Vec<FileStamp>>, ControlError> {
    let remote: Vec<String> = locations
        .iter()
        .filter(|loc| goose_io::is_remote_uri(loc))
        .cloned()
        .collect();
    let versions = match remote.first() {
        Some(first) => object_versions(open_store(first)?, remote),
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

/// Probes the versions of `locations` in order, in waves bounded by [`stamp_probe_concurrency`],
/// in one I/O call. A dataset of many files then waits for a few round trips instead of one per
/// file.
fn object_versions(
    store: Arc<dyn goose_io::ObjectStore>,
    locations: Vec<String>,
) -> Vec<ObjectVersion> {
    let concurrency = stamp_probe_concurrency();
    goose_io::run_io(async move {
        let mut versions = Vec::with_capacity(locations.len());
        for batch in locations.chunks(concurrency) {
            let mut probes: Vec<_> = batch
                .iter()
                .enumerate()
                .map(|(index, loc)| (index, store.version(loc)))
                .collect();
            let mut done: Vec<Option<ObjectVersion>> = (0..batch.len()).map(|_| None).collect();
            std::future::poll_fn(|cx| {
                probes.retain_mut(|(index, probe)| match probe.as_mut().poll(cx) {
                    std::task::Poll::Ready(version) => {
                        done[*index] = Some(version);
                        false
                    }
                    std::task::Poll::Pending => true,
                });
                if probes.is_empty() {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
            versions.extend(
                done.into_iter()
                    .map(|version| version.expect("settled probe")),
            );
        }
        versions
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
                    source
                        .as_any()
                        .downcast_ref::<goose_io::GooseTableSource>()?;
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
                    let expanded = goose_io::expand_parquet_locations(roots, credentials)
                        .map_err(ControlError::from_io)?;
                    let current = parquet_location_stamps(&expanded, credentials)?;
                    if current.is_some() && current == *files {
                        return Ok(None);
                    }
                    return self
                        .register_parquet_locations_with_options(
                            r.name.clone(),
                            roots.clone(),
                            credentials.clone(),
                            r.sink_options.clone(),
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
                pinned,
                metadata,
                credentials,
            } => {
                let probe_store = if goose_io::is_remote_uri(&r.location) {
                    Some(
                        goose_io::open_store_for_location(&r.location, credentials.clone())
                            .map_err(ControlError::from_io)?,
                    )
                } else {
                    None
                };
                let current_stamp =
                    metadata_stamp_location(&r.location, probe_store.as_ref(), credentials)?;
                if current_stamp.is_some() && current_stamp == *metadata {
                    return Ok(None);
                }
                self.register_iceberg_location(&r.name, &r.location, *pinned, credentials.clone())
                    .map(Some)
            }
        }
    }
}
