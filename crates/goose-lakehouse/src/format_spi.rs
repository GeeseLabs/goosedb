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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
#[cfg(feature = "test-utils")]
pub use goose_function::stats::ColumnStats;
#[cfg(feature = "test-utils")]
pub use goose_function::stats::can_prune_with_filters;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::RwLock;

use crate::CacheHint;
use crate::CachedObjectReader;
use crate::IoError;
use crate::LocationPolicy;
use crate::ObjectStore;
use crate::SinkCommitSummary;
use crate::SinkConfig;
use crate::TableSource;
use crate::credentials::StorageCredentials;
use crate::sink::StagedDataFile;

const MAX_MAGIC_BYTES: usize = 64;

pub(crate) fn validate_driver_name(name: &str) -> exn::Result<(), IoError> {
    if !goose_ir::SinkFormat::from_str_or_custom(name)
        .is_ok_and(|format| format.custom_driver() == Some(name))
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid or reserved format driver name"
        ));
    }
    Ok(())
}

fn extension(location: &str) -> Option<&str> {
    crate::glob_hive::data_path(location)
        .rsplit(['/', '\\'])
        .next()?
        .rsplit_once('.')
        .map(|(_, extension)| extension)
        .filter(|extension| !extension.is_empty())
}

fn matches_extension(driver: &(impl FormatDriver + ?Sized), location: &str) -> bool {
    extension(location).is_some_and(|ext| {
        driver
            .extensions()
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(ext))
    })
}

fn authorize_read(location: &str, policy: &LocationPolicy) -> exn::Result<(), IoError> {
    if crate::is_stdin_location(location) {
        exn::bail!(IoError::invalid_sql("Custom formats cannot read stdin"));
    }
    policy.check_read_path(location)
}

/// A trusted in-process reader and optional writer for an external data format.
pub trait FormatDriver: Send + Sync + std::fmt::Debug {
    fn name(&self) -> &str;
    fn extensions(&self) -> &[&str];

    /// Maximum prefix length needed for recognition. Callers read at most 64 bytes.
    fn magic_probe_len(&self) -> usize {
        0
    }

    fn matches_location(&self, location: &str, _magic: Option<&[u8]>) -> bool {
        matches_extension(self, location)
    }

    fn open_table(&self, ctx: &FormatOpenContext<'_>)
    -> exn::Result<Arc<dyn TableSource>, IoError>;

    fn decode_stage_source(
        &self,
        _payload: &[u8],
        _ctx: &FormatStageContext<'_>,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        exn::bail!(IoError::invalid_sql(
            "Format driver does not support distributed scans"
        ));
    }

    fn create_sink_writer(
        &self,
        _config: &SinkConfig,
        _schema: &Schema,
        _destination: FormatSinkDestination<'_>,
    ) -> exn::Result<Box<dyn FormatSinkWriter>, IoError> {
        exn::bail!(IoError::invalid_sql(
            "Format driver does not support writes"
        ));
    }

    /// Publishes validated staged parts. Local commits run under the sink target lock.
    fn commit_sink(
        &self,
        _config: &SinkConfig,
        _schema: &Schema,
        _files: Vec<StagedDataFile>,
    ) -> exn::Result<SinkCommitSummary, IoError> {
        exn::bail!(IoError::invalid_sql(
            "Format driver does not support commits"
        ));
    }

    fn prepare_remote_sink(
        &self,
        _config: &SinkConfig,
        _schema: &Schema,
    ) -> exn::Result<(), IoError> {
        Ok(())
    }

    fn cleanup_aborted_remote_sink(&self, _config: &SinkConfig, _run_id: &str) {}

    fn sink_file_extension(&self) -> &str {
        self.extensions().first().copied().unwrap_or("data")
    }

    fn is_single_file_sink_target(&self, location: &str) -> bool {
        extension(location).is_some_and(|ext| {
            ext.eq_ignore_ascii_case(self.sink_file_extension())
                || self
                    .extensions()
                    .iter()
                    .any(|candidate| candidate.eq_ignore_ascii_case(ext))
        })
    }
}

/// Destination for a single format part. Remote parts are uploaded after encoding.
#[derive(Debug, Clone, Copy)]
pub enum FormatSinkDestination<'a> {
    Local(&'a Path),
    Remote,
}

/// A streaming writer for one local staging file, including writes targeting remote storage.
pub trait FormatSinkWriter: Send {
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError>;

    fn estimated_bytes_written(&self) -> u64 {
        0
    }

    fn finish(self: Box<Self>) -> exn::Result<FormatSinkPart, IoError>;
}

/// Metrics and optional format metadata returned by a custom staged writer.
#[derive(Debug, Default)]
pub struct FormatSinkPart {
    pub rows_written: u64,
    pub bytes_written: u64,
    pub custom_meta_json: Option<String>,
    /// Encoded bytes for a remote part. Local writers instead close their staging file.
    pub remote_data: Option<Vec<u8>>,
}

/// Inputs and policy-checked I/O handles for opening a format source.
pub struct FormatOpenContext<'a> {
    pub name: &'a str,
    pub location: &'a str,
    pub options: &'a BTreeMap<String, String>,
    credentials: &'a StorageCredentials,
}

impl<'a> FormatOpenContext<'a> {
    pub(crate) fn new(
        name: &'a str,
        location: &'a str,
        options: &'a BTreeMap<String, String>,
        credentials: &'a StorageCredentials,
    ) -> Self {
        Self {
            name,
            location,
            options,
            credentials,
        }
    }

    pub fn location_policy(&self) -> &LocationPolicy {
        self.credentials.location_policy()
    }

    pub fn storage_credentials_wire(&self) -> Vec<crate::WireGrantEntry> {
        self.credentials.to_wire_entries()
    }

    pub fn open_cached_reader(&self) -> exn::Result<CachedObjectReader, IoError> {
        self.open_cached_reader_at(self.location)
    }

    pub fn open_cached_reader_at(
        &self,
        location: &str,
    ) -> exn::Result<CachedObjectReader, IoError> {
        authorize_read(location, self.location_policy())?;
        CachedObjectReader::open(location, self.credentials.clone())
    }

    pub fn open_store(&self) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
        self.open_store_at(self.location)
    }

    pub fn open_store_at(&self, location: &str) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
        authorize_read(location, self.location_policy())?;
        crate::opendal_store::open_reader_store(location, self.credentials.clone())
    }
}

/// Inputs and policy-checked I/O handles for reconstructing a worker's custom scan.
pub struct FormatStageContext<'a> {
    pub name: &'a str,
    pub schema: &'a Schema,
    pub location: Option<&'a str>,
    pub options: &'a BTreeMap<String, String>,
    pub blobs: &'a [Bytes],
    credentials: &'a StorageCredentials,
}

impl<'a> FormatStageContext<'a> {
    pub(crate) fn new(
        name: &'a str,
        schema: &'a Schema,
        location: Option<&'a str>,
        options: &'a BTreeMap<String, String>,
        blobs: &'a [Bytes],
        credentials: &'a StorageCredentials,
    ) -> Self {
        Self {
            name,
            schema,
            location,
            options,
            blobs,
            credentials,
        }
    }

    pub fn location_policy(&self) -> &LocationPolicy {
        self.credentials.location_policy()
    }

    pub fn storage_credentials_wire(&self) -> Vec<crate::WireGrantEntry> {
        self.credentials.to_wire_entries()
    }

    pub fn open_cached_reader(&self, location: &str) -> exn::Result<CachedObjectReader, IoError> {
        authorize_read(location, self.location_policy())?;
        CachedObjectReader::open(location, self.credentials.clone())
    }

    pub fn open_store(&self, location: &str) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
        authorize_read(location, self.location_policy())?;
        crate::opendal_store::open_reader_store(location, self.credentials.clone())
    }
}

/// Driver registrations scoped to a host or a copy-on-write session.
#[derive(Default)]
pub struct FormatRegistry {
    drivers: RwLock<BTreeMap<String, Arc<dyn FormatDriver>>>,
    count: AtomicUsize,
}

impl std::fmt::Debug for FormatRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FormatRegistry")
            .field("driver_count", &self.count.load(Ordering::Acquire))
            .finish()
    }
}

impl Clone for FormatRegistry {
    fn clone(&self) -> Self {
        let drivers = self.drivers.read().clone();
        Self {
            count: AtomicUsize::new(drivers.len()),
            drivers: RwLock::new(drivers),
        }
    }
}

impl FormatRegistry {
    pub fn is_empty(&self) -> bool {
        self.count.load(Ordering::Acquire) == 0
    }

    /// Installs a driver, returning the previous registration with the same name.
    pub fn register(
        &self,
        driver: Arc<dyn FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn FormatDriver>>, IoError> {
        let name = driver.name();
        validate_driver_name(name)?;
        if !driver.extensions().iter().all(|ext| legal_extension(ext)) {
            exn::bail!(IoError::invalid_sql("Invalid format driver extension"));
        }
        let name = name.to_owned();
        let mut drivers = self.drivers.write();
        let old = drivers.insert(name, driver);
        self.count.store(drivers.len(), Ordering::Release);
        Ok(old)
    }

    pub fn unregister(&self, name: &str) -> Option<Arc<dyn FormatDriver>> {
        if self.is_empty() {
            return None;
        }
        let mut drivers = self.drivers.write();
        let old = drivers.remove(&name.trim().to_ascii_lowercase());
        self.count.store(drivers.len(), Ordering::Release);
        old
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn FormatDriver>> {
        if self.is_empty() {
            return None;
        }
        self.drivers
            .read()
            .get(&name.trim().to_ascii_lowercase())
            .cloned()
    }

    fn snapshot(&self) -> BTreeMap<String, Arc<dyn FormatDriver>> {
        if self.is_empty() {
            return BTreeMap::new();
        }
        self.drivers.read().clone()
    }

    /// Resolves a session or worker registration before consulting the host's registry.
    pub fn resolve(&self, name: &str) -> Option<Arc<dyn FormatDriver>> {
        let host = crate::object_store::default_host();
        let lh = crate::LakehouseGlobalContext::of(&host);
        self.resolve_in(&lh, name)
    }

    pub fn resolve_in(
        &self,
        lh: &crate::LakehouseGlobalContext,
        name: &str,
    ) -> Option<Arc<dyn FormatDriver>> {
        self.get(name).or_else(|| lh.format_registry().get(name))
    }

    /// Lists recognized extensions in session-first order for directory mount discovery.
    pub fn extensions(&self) -> Vec<String> {
        let host = crate::object_store::default_host();
        let lh = crate::LakehouseGlobalContext::of(&host);
        self.extensions_in(&lh)
    }

    pub fn extensions_in(&self, lh: &crate::LakehouseGlobalContext) -> Vec<String> {
        let mut seen = BTreeSet::new();
        self.candidates_in(lh)
            .iter()
            .flat_map(|driver| driver.extensions())
            .filter_map(|ext| {
                let ext = ext.to_ascii_lowercase();
                seen.insert(ext.clone()).then_some(ext)
            })
            .collect()
    }

    fn candidates_in(&self, lh: &crate::LakehouseGlobalContext) -> Vec<Arc<dyn FormatDriver>> {
        let local = self.snapshot();
        let global = lh.format_registry();
        if std::ptr::eq(self, global.as_ref()) {
            return local.into_values().collect();
        }
        let global = global
            .snapshot()
            .into_iter()
            .filter(|(name, _)| !local.contains_key(name))
            .map(|(_, driver)| driver)
            .collect::<Vec<_>>();
        local.into_values().chain(global).collect()
    }
}

pub(crate) fn legal_extension(ext: &str) -> bool {
    !ext.is_empty()
        && ext.len() <= 64
        && ext
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

pub(crate) struct FormatCandidates(Vec<Arc<dyn FormatDriver>>);

impl FormatCandidates {
    pub(crate) fn new(registry: &FormatRegistry) -> Self {
        let host = crate::object_store::default_host();
        let lh = crate::LakehouseGlobalContext::of(&host);
        Self::new_in(&lh, registry)
    }

    pub(crate) fn new_in(lh: &crate::LakehouseGlobalContext, registry: &FormatRegistry) -> Self {
        Self(registry.candidates_in(lh))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn has_magic_probe(&self) -> bool {
        self.0.iter().any(|driver| driver.magic_probe_len() != 0)
    }

    pub(crate) fn recognizes_extension(&self, location: &str) -> bool {
        self.0
            .iter()
            .any(|driver| matches_extension(driver.as_ref(), location))
    }

    pub(crate) fn by_extension(&self, location: &str) -> Option<&dyn FormatDriver> {
        self.0
            .iter()
            .find(|driver| {
                matches_extension(driver.as_ref(), location)
                    && driver.matches_location(location, None)
            })
            .map(AsRef::as_ref)
    }

    pub(crate) fn by_magic(
        &self,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Option<&dyn FormatDriver>, IoError> {
        let len = self
            .0
            .iter()
            .map(|driver| driver.magic_probe_len())
            .max()
            .unwrap_or(0)
            .min(MAX_MAGIC_BYTES);
        if len == 0 {
            return Ok(None);
        }
        let reader = CachedObjectReader::open(location, credentials.clone())?
            .with_cache_hint(CacheHint::HotMetadata);
        let metadata = reader.file_metadata_sync()?;
        let len = len.min(usize::try_from(metadata.length).unwrap_or(usize::MAX));
        if len == 0 {
            return Ok(None);
        }
        let magic = reader
            .with_pinned_metadata(metadata)
            .read_range_sync(0, len)?;
        Ok(self
            .0
            .iter()
            .find(|driver| {
                let limit = driver.magic_probe_len().min(magic.len());
                limit != 0 && driver.matches_location(location, Some(&magic[..limit]))
            })
            .map(AsRef::as_ref))
    }
}
