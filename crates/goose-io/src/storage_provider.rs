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

//! Default [`SinkRuntime`] and [`WorkerStorageProvider`] implementation backed by `goose-io`.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use goose_vector::VectorError;
use goose_vector::WireChunkCompression;
use goose_vector::WireGrantEntry;
use goose_vector::WorkerStorageProvider;
use goose_vector::install_wire_chunk_compression;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::format_spi::FormatRegistry;
use crate::iceberg::compact::execute_compaction_group_location;
use crate::iceberg::decode_compaction_task_json;
use crate::iceberg::encode_compaction_outcome_json;
use crate::sink::DriverSinkOutcome;
use crate::sink::DriverSinkWriter;
use crate::sink::SinkConfig;
use crate::sink::cleanup_aborted_remote_sink;
use crate::sink::commit_sink;
use crate::sink::decode_driver_outcomes_json;
use crate::sink::encode_driver_outcomes_json;
use crate::sink::prepare_remote_sink;
use crate::sink::sink_spec_to_config;
use crate::sink::validate_sink_run_id;

impl SinkDriverWriter for DriverSinkWriter {
    fn set_io_wait(&mut self, wait: goose_vector::source::SinkIoWait) {
        self.io_wait = Some(wait);
    }

    fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations) {
        DriverSinkWriter::set_memory_reservations(self, reservations);
    }

    fn set_cancelled(&mut self, cancelled: Option<Arc<std::sync::atomic::AtomicBool>>) {
        DriverSinkWriter::set_cancelled(self, cancelled);
    }

    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        DriverSinkWriter::write_batch(self, batch)
    }

    fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<goose_vector::SinkEncodeTask>, IoError> {
        DriverSinkWriter::prepare_shared_batch(self, batch)
    }

    fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError> {
        let outcome = DriverSinkWriter::finish(*self)?;
        serde_json::to_vec(&outcome).map_err(|e| {
            exn::Exn::new(IoError::internal(format!(
                "Failed to encode sink outcome: {e}"
            )))
        })
    }
}

/// Upper bound (`256 MiB`) on decompressed wire chunk size to reject corrupt or malicious headers.
pub const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 256 * 1024 * 1024;

/// `lz4_flex`-backed [`WireChunkCompression`] codec isolated inside `goose-io`.
#[derive(Debug, Default)]
pub struct Lz4WireChunkCompression;

impl WireChunkCompression for Lz4WireChunkCompression {
    fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
        if raw.is_empty() || raw.len() > MAX_DECOMPRESSED_CHUNK_BYTES {
            return None;
        }
        Some(lz4_flex::block::compress(raw))
    }

    fn decompress(&self, src: &[u8], uncompressed_len: usize) -> exn::Result<Vec<u8>, VectorError> {
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let mut out = vec![0u8; uncompressed_len];
        self.decompress_into(src, &mut out)?;
        Ok(out)
    }

    fn decompress_into(&self, src: &[u8], dst: &mut [u8]) -> exn::Result<(), VectorError> {
        let uncompressed_len = dst.len();
        if uncompressed_len > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(format!(
                "Compressed wire chunk uncompressed length {uncompressed_len} exceeds {MAX_DECOMPRESSED_CHUNK_BYTES} bytes"
            )));
        }
        let written = lz4_flex::block::decompress_into(src, dst).map_err(|e| {
            exn::Exn::new(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompression failed: {e}"
            )))
        })?;
        if written != uncompressed_len {
            exn::bail!(VectorError::data_corruption(format!(
                "LZ4 wire chunk decompressed {written} bytes, expected {uncompressed_len}"
            )));
        }
        Ok(())
    }
}

/// Installs the shared `lz4_flex` block codec when no wire chunk codec is configured.
pub fn ensure_wire_chunk_compression() {
    if goose_vector::source::wire_chunk_compression().is_none() {
        install_wire_chunk_compression(Arc::new(Lz4WireChunkCompression));
    }
}

/// Publishes validated staged output on behalf of the coordinator.
pub trait SinkCommitter: std::fmt::Debug + Send + Sync {
    fn commit(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<crate::sink::SinkCommitSummary, IoError>;
}

/// Concrete storage and sink runtime backed by `goose-io` Parquet/Iceberg readers, writers,
/// and compaction handlers.
#[derive(Default, Clone)]
pub struct IoStorageProvider {
    host: Option<Arc<goose_ir::GlobalContext>>,
    io: Option<Arc<crate::IoGlobalContext>>,
    credentials: StorageCredentials,
    spill_dir: Option<PathBuf>,
    remote_spill_uri: Option<String>,
    spill_account: Option<Arc<crate::QuerySpillAccount>>,
    format_registry: Option<Arc<FormatRegistry>>,
    committer: Option<Arc<dyn SinkCommitter>>,
    goose_aliases: Option<Arc<[String]>>,
}

impl std::fmt::Debug for IoStorageProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IoStorageProvider")
            .field("credentials", &self.credentials)
            .field("spill_dir", &self.spill_dir)
            .field("remote_spill_uri", &self.remote_spill_uri)
            .field("spill_account", &self.spill_account)
            .field("format_registry", &self.format_registry)
            .field("committer", &self.committer)
            .field("goose_aliases", &self.goose_aliases)
            .finish_non_exhaustive()
    }
}

impl IoStorageProvider {
    pub fn for_host(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        credentials: StorageCredentials,
    ) -> Self {
        ensure_wire_chunk_compression();
        Self {
            host: Some(host),
            io: Some(io),
            credentials,
            ..Self::default()
        }
    }

    pub fn with_credentials(credentials: StorageCredentials) -> Self {
        ensure_wire_chunk_compression();
        Self {
            credentials,
            ..Self::default()
        }
    }

    pub fn with_host(
        mut self,
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
    ) -> Self {
        self.host = Some(host);
        self.io = Some(io);
        self
    }

    fn resolved_host_and_io(&self) -> (Arc<goose_ir::GlobalContext>, Arc<crate::IoGlobalContext>) {
        match (&self.host, &self.io) {
            (Some(host), Some(io)) => (Arc::clone(host), Arc::clone(io)),
            (Some(host), None) => (Arc::clone(host), crate::IoGlobalContext::of(host)),
            (None, Some(io)) => (crate::object_store::ambient_host(), Arc::clone(io)),
            (None, None) => crate::object_store::ambient_host_and_io(),
        }
    }

    /// Resolves custom stage sources against this registry before checking the host registry.
    pub fn with_format_registry(mut self, registry: Arc<FormatRegistry>) -> Self {
        self.format_registry = Some(registry);
        self
    }

    /// Restrict anonymous native writes to the sole table matching this destination.
    pub fn with_goose_aliases(mut self, aliases: Vec<String>) -> Self {
        self.goose_aliases = Some(aliases.into());
        self
    }

    /// Couples atomic storage publication to an enclosing catalog transaction.
    pub fn with_committer(mut self, committer: Arc<dyn SinkCommitter>) -> Self {
        self.committer = Some(committer);
        self
    }

    fn commit(
        &self,
        config: &SinkConfig,
        schema: &Schema,
        outcomes: Vec<DriverSinkOutcome>,
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let summary = match &self.committer {
            Some(committer) => committer.commit(config, schema, outcomes)?,
            None => commit_sink(config, schema, outcomes)?,
        };
        Ok(summary.to_commit_info())
    }

    fn worker_credentials(
        &self,
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<StorageCredentials, IoError> {
        Ok(if credentials.is_empty() {
            self.credentials.clone()
        } else {
            StorageCredentials::from_wire_entries(credentials)?
                .with_location_policy(self.credentials.location_policy().clone())
        })
    }

    fn sink_config(&self, spec: &SinkSpec) -> SinkConfig {
        let mut config = sink_spec_to_config(spec).with_credentials(self.credentials.clone());
        config.format_registry.clone_from(&self.format_registry);
        config.goose_aliases.clone_from(&self.goose_aliases);
        config
    }

    pub fn with_spill_account(mut self, account: Arc<crate::QuerySpillAccount>) -> Self {
        self.spill_account = Some(account);
        self
    }

    pub fn with_spill_dir(mut self, spill_dir: Option<PathBuf>) -> Self {
        ensure_wire_chunk_compression();
        self.spill_dir = spill_dir;
        self
    }

    pub fn with_remote_spill_uri(mut self, remote_spill_uri: Option<String>) -> Self {
        ensure_wire_chunk_compression();
        self.remote_spill_uri = remote_spill_uri;
        self
    }
}

fn decode_driver_parts(
    driver_outcomes: &[Vec<u8>],
) -> exn::Result<Vec<DriverSinkOutcome>, IoError> {
    let mut decoded = Vec::with_capacity(driver_outcomes.len());
    for raw in driver_outcomes {
        let outcome: DriverSinkOutcome = serde_json::from_slice(raw).map_err(|e| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Failed to decode driver sink outcome: {e}"
            )))
        })?;
        decoded.push(outcome);
    }
    Ok(decoded)
}

impl SinkRuntime for IoStorageProvider {
    fn upload_buffer_bytes(&self, spec: &SinkSpec) -> Option<usize> {
        crate::is_remote_uri(&spec.target_path)
            .then_some(crate::opendal_store::upload::UPLOAD_BYTES)
    }

    fn is_single_file_target(&self, spec: &SinkSpec) -> bool {
        if spec.format.custom_driver().is_some() {
            return self.sink_config(spec).is_single_file_target();
        }
        spec.is_single_file_target()
    }

    fn open_shuffle_store(
        &self,
        shuffle_uri: &str,
        credentials: Vec<goose_vector::WireGrantEntry>,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn goose_vector::ShuffleStore>>, IoError> {
        let creds = self.worker_credentials(credentials)?;
        let (host, io) = self.resolved_host_and_io();
        let store =
            crate::shuffle_store::OpenDalShuffleStore::open_for_host(host, io, shuffle_uri, creds)?;
        Ok(Some(Arc::new(store.with_cancellation(cancelled))))
    }

    fn open_spill_runtime(&self) -> exn::Result<Option<Arc<dyn SpillRuntime>>, IoError> {
        if self.spill_dir.is_none() && self.remote_spill_uri.is_none() {
            return Ok(None);
        }
        let (host, io) = self.resolved_host_and_io();
        let account = self
            .spill_account
            .clone()
            .unwrap_or_else(|| io.spill_governor().open_query(None));
        // Operator-configured spill roots are internal runtime storage, not SQL user targets:
        // keep cloud credentials and HTTP SSRF policy while stripping query-level grants/denials.
        let spill_creds = self.credentials.clone().with_location_policy(
            crate::LocationPolicy::default().with_http(self.credentials.location_policy().http),
        );
        let runtime = crate::spill::tiered::TieredSpillRuntime::open_for_host(
            host,
            io,
            self.spill_dir.clone(),
            self.remote_spill_uri.as_deref(),
            spill_creds,
            account.clone(),
            Some(account.cancelled_flag().clone()),
        )?;
        Ok(runtime.map(|rt| Arc::new(rt) as Arc<dyn SpillRuntime>))
    }

    fn new_run_id(&self) -> String {
        let (host, _) = self.resolved_host_and_io();
        crate::sink::lock::new_run_id_for_host(&host)
    }

    fn validate_run_id(&self, run_id: &str) -> exn::Result<(), IoError> {
        validate_sink_run_id(run_id)
    }

    fn staging_dir_for(&self, target_location: &str, run_id: &str) -> PathBuf {
        let (host, io) = self.resolved_host_and_io();
        let target = if !target_location.contains("://")
            && Path::new(target_location).is_relative()
            && let Ok(path) = crate::glob_hive::absolute_local_path_for_host(&host, target_location)
        {
            path
        } else {
            PathBuf::from(target_location)
        };
        crate::sink::lock::staging_dir_for_in(&host, &io, &target, run_id)
    }

    fn cleanup_staging_dir(&self, staging_dir: &Path) {
        let (_, io) = self.resolved_host_and_io();
        crate::sink::lock::cleanup_staging_dir_in(&io, staging_dir);
    }

    fn sink_credentials_wire(&self, spec: &SinkSpec) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        if spec.options.iceberg_catalog.is_some() || spec.options.cas_generic_catalog.is_some() {
            if !crate::is_remote_uri(&spec.target_path) {
                return Ok(Vec::new());
            }
            // A worker overwriting an existing catalog-owned generic table writes the next
            // version beside the current one, scoped strictly to that non-metadata namespace.
            let cfg = self.sink_config(spec);
            if let Some(parent) = cfg.versioned_parent() {
                return self.credentials.wire_entries_for_root(&parent);
            }
            return self.credentials.wire_entries_for_root(&spec.target_path);
        }
        Ok(self.credentials.to_wire_entries())
    }

    fn prepare_remote_sink(&self, spec: &SinkSpec, schema: &Schema) -> exn::Result<(), IoError> {
        let cfg = self.sink_config(spec);
        prepare_remote_sink(&cfg, schema)
    }

    fn cleanup_aborted_remote_sink(&self, spec: &SinkSpec, run_id: &str) {
        let cfg = self.sink_config(spec);
        cleanup_aborted_remote_sink(&cfg, run_id);
    }

    fn cleanup_worker_remote_staging(
        &self,
        _target_location: &str,
        _staging_dir: &Path,
        _worker_id: usize,
    ) {
        // Remote sinks encode 100% in memory; no worker-local staging files exist on disk.
    }

    fn open_driver_writer(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        staging_dir: &Path,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        let cfg = self.sink_config(spec);
        let writer = DriverSinkWriter::new(cfg, schema.clone(), staging_dir, worker_id, driver_id)?;
        Ok(Box::new(writer))
    }

    fn encode_worker_outcomes(&self, driver_outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
        let decoded = decode_driver_parts(driver_outcomes)?;
        encode_driver_outcomes_json(&decoded)
    }

    fn commit_sink_local(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        driver_outcomes: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let cfg = self.sink_config(spec);
        let decoded = decode_driver_parts(driver_outcomes)?;
        self.commit(&cfg, schema, decoded)
    }

    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
        expected_staging_dir: &Path,
        worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        let cfg = self.sink_config(spec);
        let mut all_outcomes = Vec::new();
        for (wid, payload) in worker_outcomes {
            let outcomes = decode_driver_outcomes_json(payload)?;
            if outcomes
                .iter()
                .any(|o| o.staging_dir != expected_staging_dir || o.worker_id != *wid)
            {
                exn::bail!(IoError::internal(
                    "Worker returned an outcome for the wrong sink stage"
                ));
            }
            all_outcomes.extend(outcomes);
        }
        self.commit(&cfg, schema, all_outcomes)
    }
}

impl WorkerStorageProvider for IoStorageProvider {
    fn decode_stage_source(
        &self,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
        replay_off_owner: bool,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        let (_, io) = self.resolved_host_and_io();
        let mut policy = self.credentials.location_policy().clone();
        policy.replay_off_owner = replay_off_owner;
        crate::stage_scan::decode_stage_source_with_registry(
            &io,
            name,
            schema,
            payload,
            credentials,
            self.format_registry.as_deref(),
            &self.credentials.clone().with_location_policy(policy),
        )
    }

    fn sink_runtime_with_credentials(
        &self,
        credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn SinkRuntime>>, IoError> {
        let creds = self.worker_credentials(credentials)?;
        Ok(Some(Arc::new(Self {
            credentials: creds,
            ..self.clone()
        })))
    }

    fn execute_compaction_task_json(&self, task_json: &[u8]) -> exn::Result<Vec<u8>, IoError> {
        let task = decode_compaction_task_json(task_json)?;
        let location = task.location();
        let outcome = if crate::is_remote_uri(&location) {
            execute_compaction_group_location(&task, &self.credentials)?
        } else {
            self.credentials
                .location_policy()
                .check_maintain_path(&location)?;
            self.credentials
                .location_policy()
                .check_maintain_path(&task.staging_dir.to_string_lossy())?;
            let creds = self.worker_credentials(task.storage_credentials.clone())?;
            crate::iceberg::compact::execute_managed_compaction_group_with_credentials(
                &task, &creds,
            )?
        };
        encode_compaction_outcome_json(&outcome)
    }
}

fn shared_provider_for_host(
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
) -> Arc<IoStorageProvider> {
    ensure_wire_chunk_compression();
    Arc::new((*io.shared_provider).clone().with_host(host, io))
}

fn shared_provider() -> Arc<IoStorageProvider> {
    let (host, io) = crate::object_store::ambient_host_and_io();
    shared_provider_for_host(host, io)
}

/// Returns the [`WorkerStorageProvider`] for `host` and `io` (zero-disk spill disabled).
pub fn io_storage_provider_for_host(
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
) -> Arc<dyn WorkerStorageProvider> {
    shared_provider_for_host(host, io)
}

/// Returns the process-wide [`WorkerStorageProvider`] backed by `goose-io` (zero-disk spill
/// disabled).
///
/// Uses [`crate::LocationPolicy::default`] (`HttpUrlPolicy::BlockMetadataAndLinkLocal`), shared
/// with [`io_sink_runtime`] for embedded/local callers; standalone workers should use
/// [`io_storage_provider_with_spill_dir`], which tightens `http` to
/// [`crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback`].
pub fn io_storage_provider() -> Arc<dyn WorkerStorageProvider> {
    shared_provider()
}

/// Returns a [`WorkerStorageProvider`] backed by `goose-io`, optionally enabling local-disk
/// operator spill under `spill_dir` (e.g., `<scratch_dir>/spill`).
///
/// Unlike [`io_storage_provider`] (which shares [`crate::LocationPolicy::default`] with
/// [`io_sink_runtime`]), standalone worker providers default to
/// [`crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback`] so ungranted HTTP scans, shuffle
/// stores, sinks, and compaction tasks cannot reach loopback or private-network endpoints, while
/// preserving coordinator-authorized local paths, `--scratch-dir`, `--cache-dir`, and explicitly
/// vended storage grants.
pub fn io_storage_provider_with_spill_dir(
    spill_dir: Option<PathBuf>,
) -> Arc<dyn WorkerStorageProvider> {
    io_storage_provider_with_spill(spill_dir, None)
}

/// Returns a [`WorkerStorageProvider`] backed by `goose-io`, optionally enabling local-disk
/// spill under `spill_dir` and/or remote object-store spill under `remote_spill_uri`.
///
/// Unconditionally enforces [`crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback`] so
/// standalone workers cannot reach loopback or private-network HTTP endpoints without explicit
/// coordinator-vended grants.
pub fn io_storage_provider_with_spill(
    spill_dir: Option<PathBuf>,
    remote_spill_uri: Option<String>,
) -> Arc<dyn WorkerStorageProvider> {
    let policy = crate::LocationPolicy::default()
        .with_http(crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback);
    io_storage_provider_with_policy(spill_dir, remote_spill_uri, policy)
}

/// Returns a [`WorkerStorageProvider`] backed by `goose-io` enforcing an explicit
/// [`crate::LocationPolicy`] (such as `LocationPolicy::confined(Vec::new())` for standalone
/// workers that deny host local paths by default).
pub fn io_storage_provider_with_policy(
    spill_dir: Option<PathBuf>,
    remote_spill_uri: Option<String>,
    policy: crate::LocationPolicy,
) -> Arc<dyn WorkerStorageProvider> {
    let (host, io) = crate::object_store::ambient_host_and_io();
    io_storage_provider_with_policy_for_host(host, io, spill_dir, remote_spill_uri, policy)
}

pub fn io_storage_provider_with_policy_for_host(
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    spill_dir: Option<PathBuf>,
    remote_spill_uri: Option<String>,
    policy: crate::LocationPolicy,
) -> Arc<dyn WorkerStorageProvider> {
    let credentials = StorageCredentials::default().with_location_policy(policy);
    Arc::new(
        IoStorageProvider::for_host(host, io, credentials)
            .with_spill_dir(spill_dir)
            .with_remote_spill_uri(remote_spill_uri),
    )
}

/// Returns the [`SinkRuntime`] for `host` and `io`.
pub fn io_sink_runtime_for_host(
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
) -> Arc<dyn SinkRuntime> {
    shared_provider_for_host(host, io)
}

/// Returns the process-wide [`SinkRuntime`] backed by `goose-io`, using
/// [`crate::LocationPolicy::default`] (`HttpUrlPolicy::BlockMetadataAndLinkLocal`) for local and
/// embedded callers.
pub fn io_sink_runtime() -> Arc<dyn SinkRuntime> {
    shared_provider()
}
