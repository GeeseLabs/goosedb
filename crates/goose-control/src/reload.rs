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

//! Server generation snapshots, workspace reload orchestration, and internal storage denials.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_dataframe::SessionContext;

use crate::AuthState;
use crate::CatalogAccessPolicy;
use crate::ControlError;
use crate::ControlPlane;
use crate::LocalWorkspaceSource;
use crate::ReloadHandler;
use crate::ReloadSummary;
use crate::Reloader;
use crate::ServerReloader;
use crate::WorkspaceLoad;
use crate::WorkspaceReloader;
use crate::WorkspaceSource;
use crate::WorkspaceSourceDocument;
use crate::WorkspaceValidator;

/// Operator configuration snapshotted once when a request or connection begins.
#[derive(Default)]
pub(crate) struct InstanceBaseline {
    pub(crate) runtime: Arc<goose_dataframe::internal::RuntimeContext>,
    pub(crate) local_roots: Vec<(String, PathBuf)>,
    pub(crate) remote_mounts: Vec<(String, String)>,
    pub(crate) tables: Option<SessionContext>,
}

#[derive(Clone, Default)]
pub(crate) struct ServerGeneration {
    pub(crate) workspace_source: Option<Arc<dyn WorkspaceSource>>,
    pub(crate) version: u64,
    pub(crate) baseline: Arc<InstanceBaseline>,
    pub(crate) auth: Arc<AuthState>,
    pub(crate) access: Option<Arc<CatalogAccessPolicy>>,
    pub(crate) rpc_auth: Option<goose_exec::distributed::transport::RpcAuthToken>,
}

impl ControlPlane {
    pub(crate) fn baseline(&self) -> Arc<InstanceBaseline> {
        self.request_generation
            .as_ref()
            .map(|g| g.baseline.clone())
            .unwrap_or_else(|| self.cluster.generation.read().baseline.clone())
    }

    pub(crate) fn auth_state(&self) -> Arc<AuthState> {
        self.request_generation
            .as_ref()
            .map(|g| g.auth.clone())
            .unwrap_or_else(|| self.cluster.generation.read().auth.clone())
    }

    pub(crate) fn access_policy(&self) -> Option<Arc<CatalogAccessPolicy>> {
        self.request_generation
            .as_ref()
            .map(|g| g.access.clone())
            .unwrap_or_else(|| self.cluster.generation.read().access.clone())
    }

    /// Installs or clears the server-owned catalog access policy on the current generation.
    pub fn set_access_policy(&self, policy: Option<CatalogAccessPolicy>) {
        let mut generation = self.cluster.generation.write();
        generation.access = policy.map(Arc::new);
        generation.version = generation.version.wrapping_add(1);
    }

    /// Pin credentials and workspace together before verifying a request, including
    /// when a JWT key lookup suspends the request across a reload.
    pub(crate) fn request_snapshot(&self) -> Self {
        let mut control = self.clone();
        control.request_generation = Some(self.cluster.generation.read().clone());
        control
    }

    pub(crate) fn is_generation_current(&self, cached: &ControlPlane) -> bool {
        let live_version = self.cluster.generation.read().version;
        cached
            .request_generation
            .as_ref()
            .is_some_and(|g| g.version == live_version)
    }

    pub fn with_reloader(self, reload: Arc<Reloader>) -> Self {
        self.with_workspace_reloader(Arc::new(move |_| reload()))
    }

    pub fn with_workspace_reloader(mut self, reload: Arc<WorkspaceReloader>) -> Self {
        self.reloader = Some(ReloadHandler::Workspace(reload));
        self
    }

    pub fn with_server_reloader(mut self, reload: Arc<ServerReloader>) -> Self {
        self.reloader = Some(ReloadHandler::Server(reload));
        self
    }

    pub fn with_workspace_source(
        mut self,
        source: Arc<dyn WorkspaceSource>,
        profile: Option<String>,
    ) -> Self {
        self.cluster.generation.write().workspace_source = Some(source);
        self.workspace_profile = profile;
        self
    }

    pub fn with_workspace_file(self, path: PathBuf, profile: Option<String>) -> Self {
        self.with_workspace_source(Arc::new(LocalWorkspaceSource::new(path)), profile)
    }

    pub fn with_workspace_validator(mut self, validator: Arc<WorkspaceValidator>) -> Self {
        self.workspace_validator = Some(validator);
        self
    }

    pub fn workspace_source(&self) -> Option<Arc<dyn WorkspaceSource>> {
        self.cluster.generation.read().workspace_source.clone()
    }

    pub fn has_remote_workspace(&self) -> bool {
        self.workspace_source()
            .is_some_and(|source| source.local_path().is_none())
    }

    pub(crate) fn workspace_profile(&self) -> Option<&str> {
        self.workspace_profile.as_deref()
    }

    pub(crate) fn workspace_validator(&self) -> Option<&Arc<WorkspaceValidator>> {
        self.workspace_validator.as_ref()
    }

    pub(crate) fn has_reloader(&self) -> bool {
        self.reloader.is_some()
    }

    /// Seed polling with the version actually used to build the initial catalog.
    pub fn set_workspace_document(&self, doc: WorkspaceSourceDocument) {
        *self.reload_lock.lock() = Some(doc);
    }

    pub fn reload(&self) -> exn::Result<ReloadSummary, ControlError> {
        let mut active = self.reload_lock.lock();
        if let Some(ReloadHandler::Server(reload)) = &self.reloader {
            let _context = self.global.enter();
            let (summary, document) = reload(None)?;
            *active = document;
            return Ok(summary);
        }
        if self.has_remote_workspace() {
            return self
                .reload_source(&mut active, None)?
                .ok_or_else(|| ControlError::internal("Missing workspace snapshot").into());
        }
        self.reload_unlocked(None)
    }

    /// Serialize the conditional GET and publication with HTTP edits. Failed
    /// reloads leave the active validator intact so the next poll can retry.
    pub fn poll_workspace(&self) -> exn::Result<Option<ReloadSummary>, ControlError> {
        let mut active = self.reload_lock.lock();
        let previous = active.as_ref().map(|doc| doc.etag.clone());
        self.reload_source(&mut active, previous.as_deref())
    }

    fn reload_source(
        &self,
        active: &mut Option<WorkspaceSourceDocument>,
        previous: Option<&str>,
    ) -> exn::Result<Option<ReloadSummary>, ControlError> {
        let Some(source) = self.workspace_source() else {
            return Ok(None);
        };
        let WorkspaceLoad::Loaded(doc) = source.load_if_changed(previous)? else {
            return Ok(None);
        };
        let summary = self.reload_unlocked(Some((&source, &doc.content)))?;
        *active = Some(doc);
        Ok(Some(summary))
    }

    pub(crate) fn reload_unlocked(
        &self,
        snapshot: Option<(&Arc<dyn WorkspaceSource>, &str)>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let _context = self.global.enter();
        let reload = self
            .reloader
            .as_ref()
            .ok_or_else(|| ControlError::conflict("Server reload is not configured"))?;
        match reload {
            ReloadHandler::Server(reload) => reload(snapshot).map(|(summary, _)| summary),
            ReloadHandler::Workspace(reload) => reload(
                snapshot.and_then(|(source, text)| source.local_path().is_none().then_some(text)),
            ),
        }
    }

    /// Detects `Goosefile.toml` table or view declarations shadowed by existing shared catalog
    /// tables (which take precedence in session overlays).
    pub fn shadowed_workspace_warnings(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
    ) -> Vec<String> {
        let shared = self.catalog.read_session();
        let shared_catalog = shared.catalog();
        if shared_catalog.is_empty() {
            return Vec::new();
        }
        let mut lower_map: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        for existing in shared_catalog.keys() {
            lower_map
                .entry(existing.to_ascii_lowercase())
                .or_insert_with(|| existing.clone());
        }
        let mut warnings = Vec::new();
        for (kind, name) in spec
            .tables
            .keys()
            .map(|n| ("table", n))
            .chain(spec.views.keys().map(|n| ("view", n)))
        {
            let existing = if shared_catalog.contains_key(name) {
                Some(name.as_str())
            } else {
                lower_map
                    .get(&name.to_ascii_lowercase())
                    .map(String::as_str)
            };
            if let Some(existing) = existing {
                warnings.push(format!(
                    "Workspace {kind} '{name}' is shadowed by existing shared catalog table '{existing}'; shared catalog takes precedence over Goosefile declaration"
                ));
            }
        }
        warnings
    }

    /// Validates that a proposed auth/access transition does not weaken active authentication
    /// or catalog access control.
    pub fn check_auth_transition(
        &self,
        auth: &AuthState,
        access: Option<&Option<CatalogAccessPolicy>>,
    ) -> exn::Result<(), ControlError> {
        let generation = self.cluster.generation.read();
        if (generation.auth.requires_auth() && !auth.requires_auth())
            || (generation.auth.cluster_auth.count() > 0 && auth.cluster_auth.count() == 0)
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable client or cluster authentication"
            ));
        }
        if let Some(next_access) = access
            && generation.access.is_some()
            && next_access.is_none()
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable catalog access control"
            ));
        }
        Ok(())
    }

    /// Stage all fallible work before publishing the new server generation.
    pub fn reload_server(
        &self,
        warehouse: Option<&str>,
        spec: &goose_io::workspace::WorkspaceSpec,
        auth: AuthState,
        access: Option<CatalogAccessPolicy>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        self.reload_server_with_source(warehouse, spec, auth, access, self.workspace_source())
    }

    pub fn reload_server_with_source(
        &self,
        warehouse: Option<&str>,
        spec: &goose_io::workspace::WorkspaceSpec,
        auth: AuthState,
        access: Option<CatalogAccessPolicy>,
        source: Option<Arc<dyn WorkspaceSource>>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let remote = source.as_ref().is_some_and(|s| s.local_path().is_none());
        let baseline = self.prepare_baseline(warehouse, Some(spec), remote)?;
        let warnings = self.shadowed_workspace_warnings(spec);
        let summary = ReloadSummary {
            reloaded: true,
            mounts: baseline.runtime.mounts().iter().count(),
            static_tokens: auth.static_count(),
            cluster_tokens: auth.cluster_auth.count(),
            restart_required_fields: Vec::new(),
            warnings,
        };
        self.publish_auth(auth, Some((baseline, source)), Some(access))?;
        self.invalidate_adhoc_epoch();
        Ok(summary)
    }

    /// Applies a complete operator workspace bootstrap and returns a [`ReloadSummary`]
    /// using the active generation's authentication token counts.
    pub fn reload_workspace_with_summary(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let baseline = self.prepare_baseline(warehouse, spec, self.has_remote_workspace())?;
        let warnings = spec
            .map(|s| self.shadowed_workspace_warnings(s))
            .unwrap_or_default();
        let mounts = baseline.runtime.mounts().iter().count();
        let (static_tokens, cluster_tokens) = {
            let mut generation = self.cluster.generation.write();
            generation.baseline = Arc::new(baseline);
            generation.version = generation.version.wrapping_add(1);
            (
                generation.auth.static_count(),
                generation.auth.cluster_auth.count(),
            )
        };
        self.invalidate_adhoc_epoch();
        Ok(ReloadSummary {
            reloaded: true,
            mounts,
            static_tokens,
            cluster_tokens,
            restart_required_fields: Vec::new(),
            warnings,
        })
    }

    pub(crate) fn publish_auth(
        &self,
        auth: AuthState,
        baseline: Option<(InstanceBaseline, Option<Arc<dyn WorkspaceSource>>)>,
        access: Option<Option<CatalogAccessPolicy>>,
    ) -> exn::Result<(), ControlError> {
        let mut generation = self.cluster.generation.write();
        if baseline.is_some()
            && ((generation.auth.requires_auth() && !auth.requires_auth())
                || (generation.auth.cluster_auth.count() > 0 && auth.cluster_auth.count() == 0))
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable client or cluster authentication"
            ));
        }
        if let Some(ref next_access) = access
            && generation.access.is_some()
            && next_access.is_none()
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable catalog access control"
            ));
        }
        let mut rpc_auth = auth.cluster_auth.rpc_auth();
        if rpc_auth.is_none() && auth.requires_auth() {
            // Without provisioned worker keys, reject all worker HTTP calls and
            // keep coordinator-owned RPC listeners private.
            rpc_auth = Some(goose_exec::distributed::transport::RpcAuthToken::new(
                goose_io::auth::generate_dev_token().map_err(ControlError::from_io)?,
            ));
        }
        self.coordinator.set_rpc_auth(rpc_auth.clone());
        generation.rpc_auth = rpc_auth;
        generation.auth = Arc::new(auth);
        if let Some((baseline, source)) = baseline {
            generation.workspace_source = source;
            generation.baseline = Arc::new(baseline);
        }
        if let Some(access) = access {
            generation.access = access.map(Arc::new);
        }
        generation.version = generation.version.wrapping_add(1);
        Ok(())
    }

    /// Applies a complete operator bootstrap and publishes it only after every statement succeeds.
    pub fn reload_workspace(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<(), ControlError> {
        let baseline = self.prepare_baseline(warehouse, spec, self.has_remote_workspace())?;
        let mut generation = self.cluster.generation.write();
        generation.baseline = Arc::new(baseline);
        generation.version = generation.version.wrapping_add(1);
        drop(generation);
        self.invalidate_adhoc_epoch();
        Ok(())
    }

    pub(crate) fn prepare_baseline(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
        remote: bool,
    ) -> exn::Result<InstanceBaseline, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let mut session = self
            .catalog
            .read_session()
            .fork()
            .with_runtime_context(Arc::default());
        let (denied_local, denied_remote) = self.internal_storage_denials();
        let mut baseline_policy = goose_io::LocationPolicy::default()
            .with_denied_local_roots(denied_local)
            .with_denied_remote_prefixes(denied_remote);
        baseline_policy.inherit_remote_grants(self.catalog.read_session().location_policy());
        session.set_location_policy(baseline_policy);
        use goose_io::mounts::MountKind;
        use goose_io::workspace::CatalogSpec;
        use goose_io::workspace::TrustPosture;
        let mut full = spec.cloned().unwrap_or_default();
        if full.catalogs.values().any(|m| m.remote_target().is_some()) {
            exn::bail!(ControlError::invalid_sql(
                "Remote catalog bindings are client-only. Configure the storage mount on the coordinator"
            ));
        }
        if let Some(location) = warehouse {
            let inferred = goose_io::mounts::MountSpec::new(
                location,
                Some("main".into()),
                [],
                session.location_policy(),
            )
            .map_err(ControlError::from_io)?;
            full.catalogs.entry("main".into()).or_insert(
                CatalogSpec::from_location(inferred.kind, location.into())
                    .map_err(ControlError::from_io)?,
            );
            full.defaults.catalog.get_or_insert_with(|| "main".into());
        }
        let posture = if remote {
            TrustPosture::RemoteUntrusted
        } else {
            TrustPosture::TrustedHost
        };
        session
            .apply_workspace(&full, posture)
            .map_err(ControlError::from_dataframe)?;
        let runtime = session.runtime_context();
        let mut local_roots = Vec::new();
        let mut remote_mounts = Vec::new();
        for mount in runtime.mounts().iter() {
            if matches!(mount.kind, MountKind::Directory | MountKind::Iceberg) {
                if goose_io::is_remote_uri(&mount.source) {
                    remote_mounts.push((mount.alias.clone(), mount.source.clone()));
                } else {
                    let path = goose_io::local_path_from_location(&mount.source)
                        .map_err(ControlError::from_io)?;
                    local_roots.push((
                        mount.alias.clone(),
                        goose_io::LocalPathPolicy::resolve_path(&path)
                            .map_err(ControlError::from_io)?,
                    ));
                }
            }
        }
        Ok(InstanceBaseline {
            runtime,
            local_roots,
            remote_mounts,
            tables: Some(session),
        })
    }

    // Call under the reader or writer gate so no publication can race binding.
    pub(crate) fn sync_adhoc_epoch(&self) -> exn::Result<(), ControlError> {
        let epoch = self
            .adhoc_write_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        self.catalog
            .sync_adhoc_epoch(epoch, &self.catalog_update.storage)
    }

    pub(crate) fn invalidate_adhoc_epoch(&self) {
        self.publish_storage_changes(std::iter::empty());
    }

    pub(crate) fn publish_storage_changes(&self, paths: impl IntoIterator<Item = String>) {
        self.catalog.clear_adhoc_sources();
        let mut history = self.catalog_update.storage.write();
        let epoch = self
            .adhoc_write_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release)
            + 1;
        for path in paths {
            history.record(path, epoch);
        }
        self.result_cache.clear();
    }

    /// Single source of truth for every coordinator-private storage location that user SQL and
    /// workspace mounts must never read or overwrite.
    pub(crate) fn internal_storage_roots(&self) -> Vec<String> {
        let opts = &self.jobs.options;
        let shuffle = self.cluster.shuffle_uri();
        [
            shuffle.as_deref(),
            opts.state_uri.as_deref(),
            self.remote_spill_uri.as_deref(),
            opts.scratch_dir.as_deref().and_then(Path::to_str),
            opts.history_dir.as_deref().and_then(Path::to_str),
            opts.notebooks_dir.as_deref().and_then(Path::to_str),
            self.spill_dir.as_deref().and_then(Path::to_str),
        ]
        .into_iter()
        .flatten()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(str::to_owned)
        .collect()
    }

    pub(crate) fn internal_storage_denials(&self) -> (Vec<PathBuf>, Vec<String>) {
        let mut denied_local = Vec::new();
        let mut denied_remote = Vec::new();
        for root in self.internal_storage_roots() {
            if goose_io::is_remote_uri(&root) {
                denied_remote.push(root);
            } else if let Ok(path) = goose_io::local_path_from_location(&root)
                && let Ok(resolved) = goose_io::LocalPathPolicy::resolve_path(&path)
            {
                denied_local.push(resolved);
            }
        }
        denied_local.sort();
        denied_local.dedup();
        denied_remote.sort();
        denied_remote.dedup();
        (denied_local, denied_remote)
    }
}
