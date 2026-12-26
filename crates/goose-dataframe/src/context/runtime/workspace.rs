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

//! Compile an active Goosefile into an isolated runtime before publishing any bindings.
mod auth;
mod tables;
pub(super) mod views;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroU32;
use std::sync::Arc;

use goose_io::IoError;
use goose_io::LocationPolicy;
use goose_io::TableSource;
use goose_io::mounts::MountSpec;
use goose_io::workspace::CatalogSpec;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceLimits;
use goose_io::workspace::WorkspaceSpec;
use goose_sample::SampleMountSpec;
use goose_vector::QueryDeadline;
use goose_vector::ReadLimits;
use goose_vector::ScanByteBudget;
pub(crate) use views::ResolvedRemoteSources;
pub(crate) use views::resolve_remote_sources;

use super::RuntimeContext;
use super::SessionContext;
use crate::DataFrameError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoteView {
    pub name: String,
    pub sql: String,
    pub endpoint: String,
    pub auth: Option<String>,
    pub read_only_catalog: Option<String>,
}

#[derive(Clone)]
pub(super) struct BoundWorkspace {
    spec: WorkspaceSpec,
    digest: String,
    limits: WorkspaceLimits,
    host_reads: ReadLimits,
    policy: LocationPolicy,
    posture: TrustPosture,
    read_only: bool,
    tables: BTreeMap<String, ExternalTable>,
    views: BTreeMap<String, views::View>,
    remote_views: Vec<RemoteView>,
}

impl BoundWorkspace {
    pub(super) fn set_default_database(&mut self, value: Option<String>) {
        self.spec.defaults.catalog = value;
    }
}

#[derive(Clone)]
struct ExternalTable {
    source: Arc<dyn TableSource>,
    locations: Vec<String>,
}

/// The engine shares one budget across a statement, including its subqueries.
/// Apply the strictest declared source ceiling to that shared budget.
pub fn workspace_limits(spec: &WorkspaceSpec) -> WorkspaceLimits {
    let mut limits = spec.limits.clone();
    let catalogs = spec.catalogs.values().filter_map(|catalog| match catalog {
        CatalogSpec::Iceberg { limits, .. }
        | CatalogSpec::Directory { limits, .. }
        | CatalogSpec::IcebergRest { limits, .. } => limits.as_ref(),
        _ => None,
    });
    for limit in catalogs.chain(spec.tables.values().filter_map(|t| t.limits.as_ref())) {
        limits.timeout_ms = limits.timeout_ms.into_iter().chain(limit.timeout_ms).min();
        limits.max_scan_bytes = limits
            .max_scan_bytes
            .into_iter()
            .chain(limit.max_scan_bytes)
            .min();
        limits.max_inflight_reads = limits
            .max_inflight_reads
            .into_iter()
            .chain(limit.max_inflight_reads)
            .min();
        limits.max_recursion_depth = limits
            .max_recursion_depth
            .into_iter()
            .chain(limit.max_recursion_depth)
            .min();
    }
    limits
}

impl RuntimeContext {
    pub fn workspace(&self) -> Option<&WorkspaceSpec> {
        self.bound.as_ref().map(|w| &w.spec)
    }

    pub fn workspace_digest(&self) -> Option<&str> {
        self.bound.as_ref().map(|w| w.digest.as_str())
    }

    pub fn workspace_limits(&self) -> WorkspaceLimits {
        self.bound
            .as_ref()
            .map(|w| w.limits.clone())
            .unwrap_or_default()
    }

    pub fn workspace_posture(&self) -> Option<&TrustPosture> {
        self.bound.as_ref().map(|w| &w.posture)
    }

    pub(super) fn bound_read_limits(&self) -> ReadLimits {
        let Some(workspace) = self.bound.as_ref() else {
            return ReadLimits::default();
        };
        let mut reads = workspace.host_reads.clone();
        reads.max_inflight = reads
            .max_inflight
            .into_iter()
            .chain(
                workspace
                    .limits
                    .max_inflight_reads
                    .and_then(NonZeroU32::new),
            )
            .min();
        reads
    }

    pub(in crate::context) fn workspace_policy(&self) -> Option<&LocationPolicy> {
        self.bound
            .as_ref()
            .filter(|w| w.posture != TrustPosture::TrustedHost)
            .map(|w| &w.policy)
    }

    pub(in crate::context) fn sync_workspace_denials(&mut self, source: &LocationPolicy) {
        if let Some(bound) = self.bound.as_mut() {
            let policy = &mut Arc::make_mut(bound).policy;
            policy.inherit_denied_locations(source);
            policy.inherit_remote_grants(source);
            policy.exclude_local_grant_roots(source.excluded_local_grant_roots());
        }
    }

    pub(in crate::context) fn deny_local_access(&mut self) {
        if let Some(bound) = self.bound.as_mut() {
            Arc::make_mut(bound).policy.deny_local_access();
        }
    }
}

fn location(uri: &str, posture: &TrustPosture) -> exn::Result<String, IoError> {
    if let TrustPosture::UntrustedProject { root } = posture {
        let path = root.join(goose_io::local_path_from_location(uri)?);
        return path
            .into_os_string()
            .into_string()
            .map_err(|_| IoError::invalid_sql("Invalid project path").into());
    }
    Ok(uri.to_owned())
}

struct Binding<'a> {
    spec: &'a WorkspaceSpec,
    posture: &'a TrustPosture,
    policy: &'a LocationPolicy,
}

impl Binding<'_> {
    fn mount(
        &self,
        name: &str,
        kind: &str,
        uri: &str,
        auth: Option<&str>,
        read_only: bool,
    ) -> exn::Result<MountSpec, IoError> {
        let resolved_uri = location(uri, self.posture)?;
        let effective_read_only =
            read_only || matches!(self.posture, TrustPosture::UntrustedProject { .. });
        let mut props = BTreeMap::from([
            ("type".into(), kind.into()),
            ("read_only".into(), effective_read_only.to_string()),
        ]);
        let catalog = self.spec.catalogs.get(name);
        if kind == "iceberg_rest"
            && let Some(CatalogSpec::IcebergRest {
                prefix,
                warehouse,
                sigv4_region,
                sigv4_service,
                ..
            }) = catalog
        {
            for (key, value) in [
                ("prefix", prefix),
                ("warehouse", warehouse),
                ("sigv4_region", sigv4_region),
                ("sigv4_service", sigv4_service),
            ] {
                if let Some(value) = value {
                    props.insert(key.into(), value.clone());
                }
            }
        }
        let mut delegation = BTreeMap::new();
        let delegated_auth = auth::attach(
            kind,
            &resolved_uri,
            &mut props,
            &mut delegation,
            self.spec,
            auth,
        )?;
        let remote = *self.posture == TrustPosture::RemoteUntrusted;
        let mut confined;
        let policy = if remote {
            confined = LocationPolicy::confined(Vec::new());
            confined.inherit_denied_locations(self.policy);
            confined.inherit_remote_grants(self.policy);
            &confined
        } else {
            self.policy
        };
        let mount = MountSpec::new(resolved_uri, Some(name.to_owned()), props, policy)?
            .with_restricted(remote);
        let _ = catalog;
        match delegated_auth {
            Some(mode) => mount.with_delegation(mode, delegation),
            None => Ok(mount),
        }
    }

    fn catalog(&self, name: &str, catalog: &CatalogSpec) -> exn::Result<MountSpec, IoError> {
        match catalog {
            CatalogSpec::Sample {
                dataset, sf, seed, ..
            } => {
                let mut sample = SampleMountSpec::for_dataset(*dataset);
                sample.scale_factor = sf.unwrap_or(sample.scale_factor);
                sample.seed = seed.unwrap_or(sample.seed);
                MountSpec::new(sample.uri(), Some(name.into()), [], self.policy)
            }
            CatalogSpec::Iceberg {
                uri,
                auth,
                read_only,
                ..
            } => self.mount(name, "iceberg", uri, auth.as_deref(), *read_only),
            CatalogSpec::Directory {
                uri,
                auth,
                read_only,
                ..
            } => self.mount(name, "directory", uri, auth.as_deref(), *read_only),
            CatalogSpec::IcebergRest {
                uri,
                auth,
                read_only,
                ..
            } => self.mount(name, "iceberg_rest", uri, auth.as_deref(), *read_only),
            CatalogSpec::Remote { .. } => unreachable!("remote catalogs do not mount locally"),
        }
    }
}

impl SessionContext {
    fn bound_mut(&mut self) -> &mut BoundWorkspace {
        Arc::make_mut(
            Arc::make_mut(&mut self.runtime)
                .bound
                .as_mut()
                .expect("workspace installed before binding relations"),
        )
    }

    pub fn workspace_digest(&self) -> Option<&str> {
        self.runtime.workspace_digest()
    }

    pub fn external_locations(&self, name: &str) -> Option<&[String]> {
        let table = self.runtime.bound.as_ref()?.tables.get(name)?;
        Arc::ptr_eq(&table.source, &self.registered_source(name)?).then_some(&table.locations)
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only || self.runtime.bound.as_ref().is_some_and(|w| w.read_only)
    }

    pub(in crate::context) fn external_storage_overlaps(
        &self,
        target: &str,
    ) -> exn::Result<bool, IoError> {
        let Some(workspace) = self.runtime.bound.as_ref().filter(|w| !w.tables.is_empty()) else {
            return Ok(false);
        };
        #[cfg(unix)]
        let identity = super::local_file_identity(target)?;
        for table in workspace.tables.values() {
            // Preserve directory roots as well as the concrete files selected by globs.
            let source = table.source.as_any();
            let files = source
                .downcast_ref::<goose_io::ParquetTableSource>()
                .map(goose_io::ParquetTableSource::keys)
                .or_else(|| {
                    source
                        .downcast_ref::<goose_io::TextTableSource>()
                        .map(goose_io::TextTableSource::keys)
                })
                .unwrap_or_default();
            for path in table.locations.iter().chain(files) {
                if super::location_within_directory(path, target)
                    || super::location_within_directory(target, path)
                {
                    return Ok(true);
                }
                #[cfg(unix)]
                if identity.is_some() && super::local_file_identity(path)? == identity {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    fn independent_table(&self, name: &str) -> bool {
        self.registered_source(name).is_some()
            && self.sink_mount(name).is_none()
            && self.external_locations(name).is_none()
    }

    pub(super) fn remove_workspace_tables(&mut self) {
        if let Some(workspace) = self.runtime.bound.clone() {
            for name in workspace.tables.keys() {
                if self.external_locations(name).is_some() {
                    self.unregister_table(name);
                }
            }
        }
    }

    pub(super) fn install_workspace_tables(&mut self) {
        if let Some(workspace) = self.runtime.bound.clone() {
            for (name, table) in &workspace.tables {
                if !self.catalog.contains_key(name) {
                    self.register_table(name, table.source.clone());
                }
            }
        }
    }

    /// Validate declarations and query dependencies without opening data sources.
    pub fn validate_workspace(
        &self,
        spec: &WorkspaceSpec,
        posture: &TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        let runtime = self.compile_declarations(spec, posture, workspace_limits(spec))?;
        self.validate_relations(spec, &runtime)?;
        let baseline = self
            .workspace_baseline
            .as_ref()
            .filter(|_| !matches!(posture, TrustPosture::UntrustedProject { .. }));
        views::dependency_order(self, spec, posture, |candidate| {
            // Sample names are known offline. For storage-backed mounts defer
            // an ambiguous exact/folded edge until the mount can be inspected.
            let Some(selected) = &spec.defaults.catalog else {
                return baseline.is_some_and(|runtime| runtime.database().is_some());
            };
            let (db, ns) = selected.split_once('.').unwrap_or((selected, "default"));
            match spec.catalogs.get(db) {
                Some(CatalogSpec::Sample { dataset, .. }) => {
                    matches!(ns, "main" | "default")
                        && dataset
                            .tables()
                            .iter()
                            .any(|table| candidate.eq_ignore_ascii_case(table))
                }
                Some(_) => true,
                None => {
                    db == "sample"
                        || baseline.is_some_and(|runtime| runtime.mounts.resolve(db).is_some())
                }
            }
        })
        .map(drop)
    }

    fn compile_declarations(
        &self,
        spec: &WorkspaceSpec,
        posture: &TrustPosture,
        limits: WorkspaceLimits,
    ) -> exn::Result<RuntimeContext, DataFrameError> {
        spec.validate_with_mounts(
            posture.clone(),
            self.workspace_baseline
                .as_deref()
                .map(RuntimeContext::mounts),
        )
        .map_err(DataFrameError::from_io)?;
        if !spec.profiles.is_empty() {
            exn::bail!(DataFrameError::invalid_sql(
                "Resolve workspace profiles before binding"
            ));
        }
        let runtime = self
            .compile_runtime(spec, posture, limits)
            .map_err(DataFrameError::from_io)?;
        Ok(runtime)
    }

    fn validate_relations(
        &self,
        spec: &WorkspaceSpec,
        runtime: &RuntimeContext,
    ) -> exn::Result<(), DataFrameError> {
        let mut names = BTreeSet::new();
        for name in spec.tables.keys().chain(spec.views.keys()) {
            if !names.insert(name.to_ascii_lowercase())
                || self.independent_table(name)
                || (self.sink_mount(name).is_some() && self.retains_mount(name, runtime))
                || name.contains(['.', '/', '\\', ':', '\0'])
            {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Invalid or conflicting workspace relation '{name}'"
                )));
            }
        }
        for table in spec.tables.values() {
            tables::validate_format(&table.format)?;
        }
        Ok(())
    }

    /// Bind a composed workspace. The caller supplies trust separately from the document.
    pub fn apply_workspace(
        &mut self,
        spec: &WorkspaceSpec,
        posture: TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        self.apply_workspace_with_catalog(spec, posture, None)
    }

    pub(crate) fn apply_workspace_with_catalog(
        &mut self,
        spec: &WorkspaceSpec,
        posture: TrustPosture,
        shared: Option<&Self>,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        if self.restricted_runtime && posture == TrustPosture::TrustedHost {
            exn::bail!(DataFrameError::access_denied(
                "Restricted sessions cannot grant host trust"
            ));
        }
        let _host = self.config.query_deadline.enter();
        let limits = workspace_limits(spec);
        let _deadline = QueryDeadline::after_ms(limits.timeout_ms).enter();
        let mut runtime = self.compile_declarations(spec, &posture, limits)?;
        if matches!(posture, TrustPosture::TrustedHost)
            && matches!(
                self.runtime.workspace_posture(),
                Some(TrustPosture::TrustedHost)
            )
        {
            runtime.temp_views.clone_from(&self.runtime.temp_views);
        }
        for (name, auth) in &spec.auth {
            if !spec.is_auth_active(name, auth) {
                continue;
            }
            if let Some(secret) = goose_io::workspace::compile_auth(name, auth, &posture)
                .map_err(DataFrameError::from_io)?
                && runtime.secrets.insert(secret).is_some()
            {
                exn::bail!(DataFrameError::access_denied(
                    "Workspace cannot replace a host credential"
                ));
            }
        }
        let mut staged = self.fork();
        staged.inherited_tables.clone_from(&self.inherited_tables);
        staged.inherited_revision = self.inherited_revision;
        staged.cancel_flag = Some(Arc::default());
        staged.query_pool = self.query_pool.clone();
        staged.replace_runtime(Arc::new(runtime));
        // Outgoing workspace readers can shadow newly published durable tables.
        // Resolve retained names under the incoming mounts before checking conflicts.
        if let Some(shared) = shared {
            staged.refresh_shared_catalog(shared);
        }
        staged.validate_relations(spec, &staged.runtime)?;
        let budget = staged.workspace_budget(&staged.runtime.workspace_limits(), None, None)?;
        let _scan = budget.enter();
        let order = views::dependency_order(&staged, spec, &posture, |candidate| {
            // An exact mount lookup error also stops SQL lookup before folding.
            // Binding will surface that error with the view's SQL location.
            staged.runtime.database().is_some()
                && !matches!(staged.resolve_adhoc_uri_source_checked(candidate), Ok(None))
        })?;
        for (name, table) in &spec.tables {
            let external = staged
                .bind_external(name, table, spec, &posture)
                .map_err(DataFrameError::from_io)?;
            staged.register_table(name, external.source.clone());
            staged.bound_mut().tables.insert(name.clone(), external);
        }
        staged.bind_views(spec, order)?;
        staged.cancel_flag = self.cancel_flag.take();
        *self = staged;
        Ok(())
    }

    fn compile_runtime(
        &self,
        spec: &WorkspaceSpec,
        posture: &TrustPosture,
        limits: WorkspaceLimits,
    ) -> exn::Result<RuntimeContext, IoError> {
        let mut policy = match posture {
            // Embedded databases may have explicitly allowed roots. Remote
            // table and view declarations always bind without local access.
            TrustPosture::RemoteUntrusted
                if self.restricted_runtime
                    && spec.tables.is_empty()
                    && spec.views.is_empty()
                    && matches!(
                        self.location_policy.local,
                        goose_io::LocalPathPolicy::Confined { .. }
                    ) =>
            {
                self.location_policy.clone()
            }
            TrustPosture::RemoteUntrusted => LocationPolicy::confined(vec![]),
            TrustPosture::TrustedHost => self.location_policy.clone(),
            TrustPosture::UntrustedProject { root } => {
                let root = goose_io::LocalPathPolicy::resolve_path(root)?;
                self.location_policy.local.check_path(&root)?;
                LocationPolicy::confined(vec![root])
            }
        };
        policy.inherit_denied_locations(self.location_policy());
        policy.inherit_remote_grants(self.location_policy());
        policy.exclude_local_grant_roots(self.location_policy().excluded_local_grant_roots());
        let mut runtime = match posture {
            TrustPosture::UntrustedProject { .. } => RuntimeContext::default(),
            _ => self
                .workspace_baseline
                .as_deref()
                .cloned()
                .unwrap_or_default(),
        };
        let binding = Binding {
            spec,
            posture,
            policy: &policy,
        };
        for (name, catalog) in &spec.catalogs {
            if matches!(catalog, CatalogSpec::Remote { .. }) {
                continue;
            }
            runtime.mounts.insert(binding.catalog(name, catalog)?);
        }
        if let Some(selected) = &spec.defaults.catalog {
            let (db, ns) = selected
                .split_once('.')
                .map_or((selected.as_str(), None), |(db, ns)| (db, Some(ns)));
            if db.eq_ignore_ascii_case("memory") {
                runtime.database = None;
                runtime.namespace = ns
                    .filter(|n| !n.eq_ignore_ascii_case("default"))
                    .map(str::to_owned);
            } else {
                runtime.database = Some(db.to_owned());
                runtime.namespace = ns.map(str::to_owned);
            }
        }
        if let Some(zone) = &spec.defaults.timezone {
            runtime.settings.insert("timezone".into(), zone.clone());
        }
        if let Some(mode) = &spec.defaults.stage_execution_mode {
            runtime.stage_mode = Some(
                mode.parse()
                    .map_err(|_| IoError::invalid_sql("Invalid stage execution mode"))?,
            );
            runtime
                .settings
                .insert("stage_execution_mode".into(), mode.clone());
        }
        let host_reads = if let Some(previous) = &self.runtime.bound {
            previous.host_reads.clone()
        } else {
            self.runtime.read_limits()?
        };
        runtime.bound = Some(Arc::new(BoundWorkspace {
            spec: spec.clone(),
            host_reads,
            digest: spec.canonical_digest(),
            limits,
            read_only: spec.defaults.read_only.unwrap_or(false)
                || matches!(posture, TrustPosture::UntrustedProject { .. }),
            policy,
            posture: posture.clone(),
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            remote_views: Vec::new(),
        }));
        Ok(runtime)
    }

    pub(crate) fn workspace_budget(
        &self,
        limits: &WorkspaceLimits,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        previous: Option<&ScanByteBudget>,
    ) -> exn::Result<ScanByteBudget, DataFrameError> {
        let ambient = ScanByteBudget::current();
        let host = &self.config.scan_byte_budget;
        let mut reads = self
            .runtime
            .read_limits()
            .map_err(DataFrameError::from_io)?;
        reads.intersect(ReadLimits {
            max_inflight: limits.max_inflight_reads.and_then(NonZeroU32::new),
            ..Default::default()
        });
        // A prepared plan retains the ledgers charged during discovery. Also
        // respect any additional caller or host limits in effect at execution.
        let parents: &[_] = match previous {
            Some(statement) => &[&ambient, host, statement],
            None => &[&ambient, host],
        };
        let observer = if cancel.is_none() && ambient.is_tracked() {
            ambient.clone()
        } else {
            ScanByteBudget::tracked_with_cancellation(
                None,
                cancel.or_else(|| self.cancel_flag.clone()),
            )
        };
        let budget = observer.with_parent_limits_and_reads(limits.max_scan_bytes, reads, parents);
        Ok(budget)
    }
}
