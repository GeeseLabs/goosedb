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

use std::collections::VecDeque;
use std::sync::Arc;

use goose_ir::TenantTag;
use parking_lot::Mutex;

use crate::credentials::StorageCredentials;
use crate::parquet_reader::ExpandedFile;
use crate::parquet_reader::IoError;
use crate::parquet_reader::ParquetListing;
use crate::parquet_reader::ParquetTableSource;

// GlobalContext owns these open-file snapshots. They contain file metadata and handles,
// never decoded rows. Fresh listings, authorization and format selection precede lookup.
#[derive(Default)]
pub(crate) struct Snapshots(Mutex<SnapshotState>);

#[derive(Default)]
struct SnapshotState {
    epoch: u64,
    entries: VecDeque<Snapshot>,
}

impl Snapshots {
    pub(crate) fn invalidate(&self, path: Option<&std::path::Path>) {
        let canonical = path.and_then(|p| crate::LocalPathPolicy::resolve_path(p).ok());
        let mut state = self.0.lock();
        state.epoch = state.epoch.wrapping_add(1);
        state.entries.retain(|entry| {
            path.is_some_and(|prefix| !entry.source.paths.iter().any(|p| p.starts_with(prefix)))
                && canonical.as_ref().is_none_or(|prefix| {
                    !entry.canonical_paths.iter().any(|p| p.starts_with(prefix))
                })
        });
    }
}

struct Snapshot {
    files: Vec<ExpandedFile>,
    canonical_paths: Vec<std::path::PathBuf>,
    versions: Vec<(u64, u64)>,
    _charge: goose_vector::RetainedBuffer,
    tenant: TenantTag,
    filename: bool,
    source: Arc<ParquetTableSource>,
}

pub(crate) const MAX_FILES: usize = 1024;
const MAX_ENTRIES: usize = 16;
const MAX_METADATA_BYTES: usize = 64 << 20;

fn max_metadata_bytes(host: &goose_ir::GlobalContext) -> usize {
    host.memory_capacity_bytes()
        .map_or(MAX_METADATA_BYTES, |mem| {
            (mem / 64).clamp(4 << 20, 256 << 20)
        })
}

impl ParquetTableSource {
    /// Share validated local snapshots only within the supplied tenant.
    pub fn open_shared_for_tenant(
        name: &str,
        locations: &[String],
        credentials: StorageCredentials,
        filename: bool,
        tenant: TenantTag,
    ) -> exn::Result<Arc<Self>, IoError> {
        Self::open_shared_for_tenant_for_host(
            crate::parquet_reader::ambient_host(),
            name,
            locations,
            credentials,
            filename,
            tenant,
        )
    }

    pub fn open_shared_for_tenant_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        locations: &[String],
        credentials: StorageCredentials,
        filename: bool,
        tenant: TenantTag,
    ) -> exn::Result<Arc<Self>, IoError> {
        ParquetListing::expand(locations, &credentials)?.open_for_tenant_for_host(
            host,
            name,
            credentials,
            filename,
            tenant,
        )
    }
}

impl ParquetListing {
    fn local_versions(&self) -> Option<Vec<(u64, u64)>> {
        if !cfg!(unix)
            || self.files.len() > MAX_FILES
            || self.files.iter().any(|f| crate::is_remote_uri(&f.uri))
        {
            return None;
        }
        self.files
            .iter()
            .map(|file| {
                let path = crate::local_path_from_location(&file.uri).ok()?;
                crate::object_store::local::regular_file_version(&path)
            })
            .collect()
    }

    pub(crate) fn open_shared(
        self,
        name: &str,
        credentials: StorageCredentials,
        filename: bool,
    ) -> exn::Result<Arc<ParquetTableSource>, IoError> {
        self.open_shared_for_host(
            crate::parquet_reader::ambient_host(),
            name,
            credentials,
            filename,
        )
    }

    pub(crate) fn open_shared_for_host(
        self,
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        credentials: StorageCredentials,
        filename: bool,
    ) -> exn::Result<Arc<ParquetTableSource>, IoError> {
        self.open_for_tenant_for_host(host, name, credentials, filename, TenantTag::default())
    }

    fn open_for_tenant_for_host(
        self,
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        credentials: StorageCredentials,
        filename: bool,
        tenant: TenantTag,
    ) -> exn::Result<Arc<ParquetTableSource>, IoError> {
        let versions = self.local_versions();
        let io = crate::IoGlobalContext::of(&host);
        let epoch = if let Some(versions) = &versions {
            let mut state = io.parquet_snapshots.0.lock();
            let epoch = state.epoch;
            if let Some(index) = state.entries.iter().rposition(|s| {
                s.source.name == name
                    && s.tenant == tenant
                    && s.filename == filename
                    && s.source.storage_credentials == credentials
                    && s.files == self.files
                    && s.versions == *versions
            }) {
                let entry = state.entries.remove(index).expect("matched snapshot");
                let source = entry.source.clone();
                state.entries.push_back(entry);
                drop(state);
                // In-place writes can preserve every stat field within one clock tick.
                // Only the complete footer key can recover the same decoded metadata.
                let mut scratch = Vec::new();
                let mut unchanged = true;
                for file in source.files.eager_slice() {
                    let pread = file.pread.as_ref().expect("cached local file");
                    let (metadata, _) =
                        crate::parquet_reader::metadata::read_local_with_exactness_in(
                            &io,
                            pread,
                            &file.path,
                            &mut scratch,
                            &crate::parquet_reader::uninterrupted,
                        )?;
                    if !Arc::ptr_eq(&metadata, &file.metadata) {
                        unchanged = false;
                        break;
                    }
                }
                if unchanged {
                    return Ok(source);
                }
            }
            epoch
        } else {
            0
        };

        let mut source = ParquetTableSource::open_expanded_locations_for_host(
            Arc::clone(&host),
            name,
            &self.files,
            &self.sizes,
            credentials,
            self.has_glob_or_dir,
            true,
        )?;
        source.object_store_opts.tenant = tenant.clone();
        if !tenant.is_default()
            && let crate::parquet_reader::ParquetFiles::Eager(files) = &mut source.files
        {
            for file in files {
                file.pread = file
                    .pread
                    .take()
                    .map(|reader| reader.with_tenant(tenant.clone()));
            }
        }
        let source = Arc::new(if filename {
            source.with_filename()
        } else {
            source
        });
        if let Some(versions) = versions {
            // Compare the actual open descriptors with the pre-open stat. A concurrent
            // rename may have replaced and even restored the pathname during parsing.
            let bytes = source
                .files
                .eager_slice()
                .iter()
                .fold(0usize, |total, file| {
                    // Include the reader's footer copy, derived statistics and schemas, and
                    // headroom for the decoded page indexes referenced by the footer.
                    let mut size = file.metadata.memory_size().saturating_mul(4);
                    for col in file
                        .metadata
                        .row_groups()
                        .iter()
                        .flat_map(|rg| rg.columns())
                    {
                        for len in [col.offset_index_length(), col.column_index_length()]
                            .into_iter()
                            .flatten()
                        {
                            size = size.saturating_add((len as usize).saturating_mul(16));
                        }
                    }
                    total.saturating_add(size)
                });
            if bytes <= max_metadata_bytes(&host)
                && source.files.eager_slice().len() == versions.len()
                && source
                    .files
                    .eager_slice()
                    .iter()
                    .zip(&versions)
                    .all(|(file, v)| file.pread.as_ref().and_then(|p| p.version().ok()) == Some(*v))
            {
                let Some(charge) = goose_vector::ContainerMemory::try_retain_buffer(
                    goose_vector::ContainerMemory::current_for_host(&host),
                    bytes,
                ) else {
                    return Ok(source);
                };
                let Some(canonical_paths) =
                    source.paths.iter().map(|p| p.canonicalize().ok()).collect()
                else {
                    return Ok(source);
                };
                let mut state = io.parquet_snapshots.0.lock();
                if state.epoch != epoch {
                    return Ok(source);
                }
                let entries = &mut state.entries;
                entries.retain(|s| {
                    s.source.name != name
                        || s.tenant != tenant
                        || s.files != self.files
                        || s.filename != filename
                        || s.source.storage_credentials != source.storage_credentials
                });
                while entries.len() == MAX_ENTRIES
                    || entries.iter().map(|s| s.files.len()).sum::<usize>() + self.files.len()
                        > MAX_FILES
                {
                    entries.pop_front();
                }
                entries.push_back(Snapshot {
                    files: self.files,
                    canonical_paths,
                    versions,
                    _charge: charge,
                    tenant,
                    filename,
                    source: source.clone(),
                });
            }
        }
        Ok(source)
    }
}
