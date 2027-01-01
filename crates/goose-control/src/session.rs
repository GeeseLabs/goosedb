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

//! Control-plane construction, session overlays, shuffle wiring, job store attachment, and worker
//! joins.

use std::path::PathBuf;
use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_exec::ExecutionConfig;

use crate::ClusterState;
use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::ControlPlaneConfig;
use crate::JobManager;
use crate::JobOptions;
use crate::JobStore;
use crate::JobStoreTier;
use crate::MemoryJobStore;
use crate::QueryHistory;
use crate::ResultCacheStats;
use crate::TableAccess;
use crate::TableResource;
use crate::WorkerBootstrapDto;
use crate::WorkerEntry;
use crate::catalog;
use crate::cluster;
use crate::jobs;
use crate::result_cache;

impl ControlPlane {
    pub fn new(cfg: ControlPlaneConfig) -> Self {
        let effective_shuffle_uri = cfg.shuffle_uri.clone().filter(|uri| !uri.trim().is_empty());
        let mut exec_cfg =
            ExecutionConfig::default().with_memory_limit_bytes(cfg.memory_limit_bytes);
        if cfg.num_threads > 0 {
            exec_cfg = exec_cfg.with_num_drivers(cfg.num_threads);
        }
        exec_cfg.shuffle_mode = cfg.shuffle_mode;
        exec_cfg.shuffle_wire_compression = cfg.shuffle_wire_compression;
        exec_cfg.shuffle_uri = effective_shuffle_uri.clone();
        let mut location_policy = if cfg.allow_local_paths {
            let mut policy = goose_io::LocationPolicy::default();
            if !matches!(cfg.mode.as_str(), "cli" | "sql") {
                policy.http = goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
            }
            policy
        } else {
            let roots = cfg
                .allowed_local_roots
                .iter()
                .chain(&cfg.warehouse_dir)
                .filter_map(|path| path.canonicalize().ok())
                .collect();
            goose_io::LocationPolicy::confined(roots)
        };
        if !cfg.location_grants.is_empty() {
            location_policy = location_policy.with_grants(cfg.location_grants.clone());
        }
        let catalog = ControlCatalog::new(exec_cfg).with_location_policy(location_policy);
        if !cfg.default_storage_credentials.is_empty() {
            catalog.set_default_storage_credentials(cfg.default_storage_credentials.clone());
        }
        let global = Arc::clone(catalog.read_session().global_context());
        let sink_runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(
            goose_lakehouse::IoStorageProvider::with_credentials(
                cfg.default_storage_credentials.clone(),
            )
            .with_spill_dir(cfg.spill_dir.clone())
            .with_remote_spill_uri(cfg.remote_spill_uri.clone()),
        );
        let cluster = Arc::new(ClusterState::with_global_context(
            cfg.scale_out_threshold_bytes,
            Arc::clone(&global),
        ));
        cluster.set_shuffle_uri(effective_shuffle_uri);
        let ids = Arc::new(jobs::JobIdGenerator::new());
        let history = Arc::new(QueryHistory::with_global_and_ids(
            cfg.max_history,
            Arc::clone(&global),
            Arc::clone(&ids),
        ));
        let job_requests = Arc::new(crate::http_server::JobRequests::with_global_context(
            Arc::clone(&global),
        ));
        let instance = Arc::new(crate::ControlInstance {
            portal_pool: Default::default(),
            cancel_pool: jobs::ControlPool::cancel(&global),
            io_pool: jobs::ControlPool::io(&global),
            jobs: Arc::new(JobManager::in_memory_with_global(
                Arc::new(MemoryJobStore::new(cfg.max_history)),
                Arc::clone(&global),
                ids,
            )),
            global: Arc::clone(&global),
            coordinator: Arc::new(
                Coordinator::with_sink_runtime_for_host(global, sink_runtime)
                    .with_worker_activity(cluster.clone())
                    .with_advertise_host(cfg.coordinator_advertise_host),
            ),
            reloader: None,
            reload_lock: Arc::default(),
            table_authorizer: None,
            history,
            cluster,
            result_cache: Arc::new(result_cache::ResultCache::new(cfg.result_cache)),
            draining: Arc::default(),
            job_requests,
            coordinator_http_url: Arc::default(),
            spilled_bytes: Default::default(),
            query_metrics: Arc::default(),
            cors_allow_origins: cfg.cors_allow_origins.into(),
            mode: cfg.mode,
            warehouse_dir: cfg.warehouse_dir,
            warehouse_location: cfg.warehouse_location,
            spill_dir: cfg.spill_dir,
            remote_spill_uri: cfg.remote_spill_uri,
            slow_query_threshold_ms: cfg.slow_query_threshold_ms,
            pg_port: cfg.pg_port,
            ui_focus: cfg.ui_focus,
            default_storage_credentials: cfg.default_storage_credentials,
            shuffle_credentials: cfg.shuffle_credentials,
            state_credentials: cfg.state_credentials,
            catalog_update: Arc::default(),
            adhoc_write_epoch: Arc::default(),
        });
        Self {
            instance,
            principal: Arc::new(goose_io::auth::Principal::operator()),
            caller: None,
            tenant: Default::default(),
            catalog,
            request_generation: None,
            operator_runtime: None,
            overlay: false,
        }
    }

    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.tenant = Some(tenant);
        self
    }

    pub fn tenant(&self) -> goose_ir::TenantTag {
        self.tenant.clone().unwrap_or_default()
    }

    pub fn session_overlay_with_tenant(&self, tenant: goose_ir::TenantTag) -> Self {
        self.session_overlay().with_tenant(tenant)
    }

    /// Uses an explicit host context for requests and new SQL session overlays.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        self.catalog = self.catalog.fork_with_global_context(global.clone());
        if !Arc::ptr_eq(&self.global, &global) {
            self.portal_pool = Default::default();
            self.cancel_pool = jobs::ControlPool::cancel(&global);
            self.io_pool = jobs::ControlPool::io(&global);
            self.cluster.set_global_context(Arc::clone(&global));
            self.jobs.set_global_context(Arc::clone(&global));
            self.history.set_global_context(Arc::clone(&global));
            self.job_requests.set_global_context(Arc::clone(&global));
            self.global = global;
        }
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    pub fn result_cache_stats(&self) -> ResultCacheStats {
        self.result_cache.stats()
    }

    pub fn clear_result_cache(&self) {
        self.result_cache.clear();
    }

    /// Creates an isolated SQL session using the current operator baseline.
    pub fn session_overlay(&self) -> Self {
        let baseline = self.baseline();
        let mut overlay = self.clone();
        overlay.overlay = true;
        overlay.operator_runtime = Some(Arc::clone(&baseline.runtime));
        let can_maintain_scope = self.principal.scopes.contains("query:maintain")
            || self.principal.scopes.contains("query:write");
        let mut excluded_local_roots = Vec::new();
        let permitted_local_roots: Vec<PathBuf> = if overlay.has_table_policy() {
            let policy = overlay.table_policy();
            let mount_permitted = |resource: &TableResource<'_>| {
                policy
                    .authorize(&self.principal, TableAccess::Select, resource)
                    .is_ok()
                    || (can_maintain_scope
                        && policy
                            .authorize(&self.principal, TableAccess::Maintain, resource)
                            .is_ok())
            };
            if let Some(warehouse_dir) = self.warehouse_dir.as_deref() {
                let resolved = goose_io::LocalPathPolicy::resolve_path(warehouse_dir)
                    .unwrap_or_else(|_| warehouse_dir.to_path_buf());
                let wh_str = resolved.to_string_lossy();
                if !mount_permitted(&TableResource {
                    table_name: "*",
                    mount_alias: Some("main"),
                    location: Some(wh_str.as_ref()),
                }) {
                    excluded_local_roots.push(resolved);
                }
            }
            let mut permitted = Vec::new();
            for (alias, root) in &baseline.local_roots {
                let root_str = root.to_string_lossy();
                if mount_permitted(&TableResource {
                    table_name: "*",
                    mount_alias: Some(alias.as_str()),
                    location: Some(root_str.as_ref()),
                }) {
                    permitted.push(root.clone());
                } else {
                    excluded_local_roots.push(root.clone());
                }
            }
            permitted
        } else {
            baseline
                .local_roots
                .iter()
                .map(|(_, root)| root.clone())
                .collect()
        };
        let max_grant_mode = if self.jobs.options.read_only {
            Some(goose_io::policy::GrantMode::Read)
        } else if self.principal.scopes.contains("query:write") {
            None
        } else if self.principal.scopes.contains("query:maintain") {
            Some(goose_io::policy::GrantMode::Maintain)
        } else {
            Some(goose_io::policy::GrantMode::Read)
        };
        let (mut denied_local, mut denied_remote) = self.internal_storage_denials();
        if !excluded_local_roots.is_empty() {
            denied_local.extend(excluded_local_roots.iter().cloned());
        }
        if overlay.has_table_policy() {
            let policy = overlay.table_policy();
            for (alias, loc) in &baseline.remote_mounts {
                let resource = TableResource {
                    table_name: "*",
                    mount_alias: Some(alias.as_str()),
                    location: Some(loc.as_str()),
                };
                if policy
                    .authorize(&self.principal, TableAccess::Select, &resource)
                    .is_err()
                    && (!can_maintain_scope
                        || policy
                            .authorize(&self.principal, TableAccess::Maintain, &resource)
                            .is_err())
                {
                    denied_remote.push(loc.clone());
                }
            }
        }
        let session_runtime = if baseline
            .runtime
            .database()
            .is_some_and(|catalog| !overlay.may_show_catalog_in(&baseline.runtime, catalog))
        {
            Arc::new(baseline.runtime.without_default_database())
        } else {
            baseline.runtime.clone()
        };
        overlay.catalog = self.catalog.fork_for_session(
            session_runtime,
            catalog::SessionPolicyOverlay {
                local_roots: &permitted_local_roots,
                excluded_local_roots: &excluded_local_roots,
                max_grant_mode,
                denied_local_roots: &denied_local,
                denied_remote_prefixes: &denied_remote,
            },
            baseline.tables.as_ref(),
            !matches!(self.mode.as_str(), "cli" | "sql"),
        );
        {
            let mut state = overlay.catalog.write_state();
            state.session.set_caller_identity(self.caller.clone());
            if overlay.has_table_policy() {
                let policy = overlay.table_policy();
                let principal = self.principal.clone();
                let locations: std::collections::BTreeMap<_, _> = state
                    .session
                    .table_stamps()
                    .iter()
                    .map(|(name, stamp)| (name.clone(), stamp.location.clone()))
                    .collect();
                state
                    .session
                    .set_catalog_filter(move |table_name, mount_alias, location, scan| {
                        let access = if scan {
                            TableAccess::Select
                        } else {
                            TableAccess::Show
                        };
                        let location =
                            location.or_else(|| locations.get(table_name).map(String::as_str));
                        policy
                            .authorize(
                                &principal,
                                access,
                                &TableResource {
                                    table_name,
                                    mount_alias,
                                    location,
                                },
                            )
                            .is_ok()
                    });
            }
            state
                .session
                .set_catalog_suggestions(self.principal.scopes.contains("query:read"));
        }
        overlay
    }

    pub(crate) fn query_read_limits(
        &self,
        _overlay: Option<&goose_lakehouse::workspace::WorkspaceSpec>,
        submission: Option<std::num::NonZeroU32>,
    ) -> exn::Result<goose_vector::ReadLimits, ControlError> {
        let host = self.operator_runtime();
        let mut limits = host.read_limits().map_err(ControlError::from_io)?;
        limits.intersect(
            self.catalog
                .read_session()
                .runtime_context()
                .read_limits()
                .map_err(ControlError::from_io)?,
        );
        limits.max_inflight = limits.max_inflight.into_iter().chain(submission).min();
        Ok(limits)
    }

    pub(crate) fn configure_shuffle(
        &self,
        config: &mut ExecutionConfig,
    ) -> exn::Result<(), ControlError> {
        let goose_exec::ExecutionMode::DistributedTcp { ref worker_addrs } = config.execution_mode
        else {
            return Ok(());
        };
        let tunnel_multi = worker_addrs.len() > 1
            && worker_addrs
                .iter()
                .any(|addr| goose_distributed::transport::is_tunnel_addr(addr));
        if config.shuffle_mode == goose_exec::ShuffleMode::Auto && tunnel_multi {
            config.shuffle_mode = goose_exec::ShuffleMode::ObjectStore;
        }
        let needs_remote_shuffle = match config.shuffle_mode {
            goose_exec::ShuffleMode::ObjectStore => true,
            goose_exec::ShuffleMode::Auto => config
                .shuffle_uri
                .as_deref()
                .is_some_and(|uri| !uri.trim().is_empty()),
            goose_exec::ShuffleMode::DirectTcp => false,
        };
        if !needs_remote_shuffle {
            return Ok(());
        }
        let Some(root) = config
            .shuffle_uri
            .as_deref()
            .filter(|uri| !uri.trim().is_empty())
        else {
            let message = if tunnel_multi {
                "Multi-worker tunnel execution requires object-store shuffle, but --shuffle-uri is not configured; set --shuffle-uri <s3://...> (GOOSE_SHUFFLE_URI / [server].shuffle_uri) or use direct-tcp workers"
            } else {
                "Object-store shuffle (--shuffle-mode object-store) requires an explicit --shuffle-uri <s3://...> (GOOSE_SHUFFLE_URI / [server].shuffle_uri), or use --shuffle-mode direct-tcp"
            };
            exn::bail!(ControlError::invalid_sql(message));
        };
        if !goose_io::is_remote_uri(root) {
            exn::bail!(ControlError::invalid_sql(
                "shuffle_uri must be a remote object-store URI (for example s3://bucket/_goose_shuffle); use scratch_dir for local node spill and cache"
            ));
        }
        let credentials = match self.shuffle_credentials.as_ref().filter(|c| !c.is_empty()) {
            Some(creds) => creds.clone(),
            None => {
                let runtime = self.operator_runtime();
                match runtime.secrets().for_operator_location(root) {
                    Some(secret) => secret
                        .storage_credentials(root)
                        .map_err(ControlError::from_io)?,
                    None => self.default_storage_credentials.clone(),
                }
            }
        };
        config.shuffle_credentials = credentials
            .wire_entries_for_root(root)
            .map_err(ControlError::from_io)?;
        Ok(())
    }

    /// Registers a format for this coordinator and the sessions created from it.
    pub fn register_format_driver(
        &self,
        driver: Arc<dyn goose_lakehouse::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_lakehouse::FormatDriver>>, ControlError> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .register_format_driver(driver)
            .map_err(ControlError::from_dataframe)
    }

    pub fn unregister_format_driver(
        &self,
        name: &str,
    ) -> Option<Arc<dyn goose_lakehouse::FormatDriver>> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .unregister_format_driver(name)
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_lakehouse::FormatDriver>> {
        self.catalog.read_session().format_driver(name)
    }

    pub(crate) fn enter_inspection_limits(&self, timeout_ms: Option<u64>) -> impl Drop {
        struct Limits<D, B>(D, B);
        impl<D, B> Drop for Limits<D, B> {
            fn drop(&mut self) {}
        }

        let timeout = timeout_ms
            .into_iter()
            .chain(self.jobs.options.default_timeout_ms)
            .chain(self.principal.quota.max_timeout_ms)
            .min();
        let deadline = goose_vector::QueryDeadline::after_ms_for_host(&self.global, timeout)
            .enter_for_host(Arc::clone(&self.global));
        let current = goose_vector::ScanByteBudget::current();
        let budget = if current.remaining().is_none() && current.progress().is_none() {
            Some(
                goose_vector::ScanByteBudget::new(
                    self.jobs
                        .options
                        .default_max_scan_bytes
                        .into_iter()
                        .chain(self.principal.quota.max_scan_bytes)
                        .min(),
                )
                .enter(),
            )
        } else {
            None
        };
        Limits(deadline, budget)
    }

    pub(crate) fn apply_remote_workspace(
        &self,
        spec: &goose_lakehouse::workspace::WorkspaceSpec,
    ) -> exn::Result<(), ControlError> {
        if spec == &goose_lakehouse::workspace::WorkspaceSpec::default() {
            return Ok(());
        }
        self.authorize_workspace(spec)?;
        if !self.principal.scopes.contains("query:read")
            && (!spec.tables.is_empty() || !spec.views.is_empty())
        {
            exn::bail!(ControlError::access_denied(
                "Binding workspace relations requires query:read"
            ));
        }
        let mut state = self.catalog.write_state();
        for (name, table) in &spec.tables {
            for uri in table.uri.as_ref() {
                self.check_resource(&state.session, name, None, uri, TableAccess::Select)?;
            }
        }
        state
            .session
            .apply_workspace(
                spec,
                goose_lakehouse::workspace::TrustPosture::RemoteUntrusted,
            )
            .map_err(ControlError::from_dataframe)
    }

    pub fn apply_workspace(
        &self,
        spec: &goose_lakehouse::workspace::WorkspaceSpec,
        posture: goose_lakehouse::workspace::TrustPosture,
    ) -> exn::Result<(), ControlError> {
        self.catalog
            .write_state()
            .session
            .apply_workspace(spec, posture)
            .map_err(ControlError::from_dataframe)?;
        Ok(())
    }

    pub fn with_job_store(
        mut self,
        store: Arc<dyn JobStore>,
        mut options: JobOptions,
    ) -> exn::Result<Self, ControlError> {
        if options.job_store_tier == JobStoreTier::ObjectStore
            && let Some(root) = options.state_uri.as_deref()
            && options.state_credentials.is_none()
        {
            options.state_credentials = Some(match &self.state_credentials {
                Some(creds) => creds.clone(),
                None => match self
                    .baseline()
                    .runtime
                    .secrets()
                    .for_operator_location(root)
                {
                    Some(secret) => secret
                        .storage_credentials(root)
                        .map_err(ControlError::from_io)?,
                    None => self.default_storage_credentials.clone(),
                },
            });
        }
        if options.history_dir.is_none() {
            options.history_dir = options
                .scratch_dir
                .as_ref()
                .filter(|dir| !dir.as_os_str().is_empty())
                .map(|dir| dir.join("history"));
        }
        let ids = Arc::clone(&self.history.ids);
        if let Some(dir) = &options.history_dir {
            if dir.as_os_str().is_empty() || dir.to_str().is_none() {
                exn::bail!(ControlError::invalid_request(
                    "Expected a non-empty UTF-8 query history path"
                ));
            }
            let global = Arc::clone(&self.global);
            self.history = Arc::new(
                QueryHistory::open_with_global_and_ids(
                    dir,
                    self.history.max_entries,
                    global,
                    Arc::clone(&ids),
                )
                .map_err(|e| ControlError::internal(format!("Cannot open query history: {e}")))?,
            );
        }
        if let Some(job) = store.list(None, 1).first() {
            ids.resume_after(&job.job_id);
            jobs::resume_after(&job.job_id);
        }
        let auth = options.take_auth();
        let global = Arc::clone(&self.global);
        self.jobs = Arc::new(JobManager::new_with_global(store, options, global, ids)?);
        self.publish_auth(auth, None, None)?;
        self.cluster
            .set_coordinator_id(self.jobs.coordinator_id().to_owned());
        Ok(self)
    }

    pub fn begin_drain(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set_coordinator_http_url(&self, url: String) {
        *self.coordinator_http_url.write() = Some(url);
    }

    pub(crate) fn worker_bootstrap(&self) -> WorkerBootstrapDto {
        WorkerBootstrapDto {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            mode: self.mode.clone(),
            draining: self.is_draining(),
            coordinator_http_url: self.coordinator_http_url.read().clone(),
        }
    }

    /// Resolves a data source without registering it in the catalog.
    pub fn inspect_source(
        &self,
        location: &str,
    ) -> exn::Result<Arc<dyn goose_vector::TableSource>, ControlError> {
        let _context = self.global.enter();
        let _limits = self.enter_inspection_limits(None);
        self.check_location(&self.catalog.read_session(), location, TableAccess::Select)?;
        self.catalog
            .read_session()
            .inspect_adhoc_location(location)
            .map_err(ControlError::from_io)?
            .ok_or_else(|| {
                ControlError::table_not_found("No source at the requested location").into()
            })
    }

    /// Whether remote workers may register and connect to this control plane.
    ///
    /// Local workbench sessions (`goose ui`) run unauthenticated on loopback and never accept
    /// remote worker registrations or outbound worker tunnels.
    pub fn allows_remote_workers(&self) -> bool {
        self.mode != "ui"
    }

    /// Registers a catalog-free stateless worker in cluster state after a single `Ping`/`Pong`
    /// health probe (O(1) join with zero catalog lock and zero per-table RPCs).
    pub fn register_worker(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.register_worker_instance(
            worker_id,
            rpc_addr,
            http_addr,
            cpu_cores,
            None,
            cluster::WorkerBuildInfo::current(),
        )
    }

    pub(crate) fn register_worker_instance(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
        expected_instance: Option<u64>,
        build: cluster::WorkerBuildInfo,
    ) -> exn::Result<WorkerEntry, ControlError> {
        use goose_distributed::protocol::WireMessage;
        let _context = self.global.enter();
        if !self.allows_remote_workers() {
            exn::bail!(ControlError::access_denied(
                "Remote worker registration is disabled in ui mode"
            ));
        }
        ClusterState::validate_worker_endpoint(&worker_id, &rpc_addr)?;
        let observed = self.cluster.registration_snapshot(&worker_id);
        let auth = self.cluster.rpc_auth();
        let probe = goose_distributed::transport::send_rpc_with_auth(
            &rpc_addr,
            &WireMessage::ping(),
            auth.as_ref(),
        )
        .map_err(ControlError::from_distributed)
        .and_then(|response| match response {
            WireMessage::Pong {
                instance_id,
                slot_capacity,
                ..
            } => Ok((instance_id, slot_capacity)),
            _ => Err(
                ControlError::transport("Worker did not acknowledge the registration probe").into(),
            ),
        });
        let (instance_id, capacity) = probe.inspect_err(|_| {
            if let Some(entry) = observed.as_ref().filter(|entry| {
                entry.rpc_addr == rpc_addr
                    && expected_instance.is_none_or(|id| id == entry.instance_id)
            }) {
                self.cluster.invalidate_worker(entry);
            }
        })?;
        if expected_instance.is_some_and(|expected| expected != instance_id) {
            exn::bail!(ControlError::cas_conflict(
                "Worker instance changed during join"
            ));
        }
        let entry = self
            .cluster
            .start_worker_registration(cluster::WorkerRegistration {
                worker_id,
                http_addr,
                cpu_cores,
                slot_capacity: capacity as usize,
                memory_budget_bytes: None,
                instance_id,
                build,
                transport: cluster::WorkerTransport::Direct {
                    rpc_addr,
                    observed_generation: observed.map(|entry| entry.generation),
                },
            })?;
        self.cluster.finish_worker_registration(&entry)
    }
}
