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

mod maintenance;
mod registration;
mod types;
mod view;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_io::IcebergTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::LogicalPlan;
use goose_ir::SinkFormat;
use goose_sql::SchemaProvider;
use parking_lot::RwLock;

pub use self::types::*;
pub use self::view::CatalogView;
pub(crate) use self::view::ResolvedCatalogTable;
use crate::ControlError;

#[derive(Clone)]
pub(crate) struct RegistrationStamp {
    pub(crate) location: String,
    explicit_location: bool,
    pub(crate) revision: String,
    pub(crate) registration: Registration,
}

pub(crate) struct CatalogState {
    pub(crate) session: SessionContext,
    pub(crate) registrations: BTreeMap<String, RegistrationStamp>,
    pub(crate) adhoc_epoch: u64,
    pub(crate) memory_epoch: u64,
}

impl CatalogState {
    fn import_sources(&mut self, staged: &ControlCatalog, records: Vec<TableRecord>) {
        let src = staged.state.read();
        for mut record in records {
            // Storage metadata does not encode SQL LOCATION. A refresh of
            // the same path retains its binding even if it has a mount alias.
            record.sink_options.explicit_location |=
                self.registrations.get(&record.name).is_some_and(|stamp| {
                    stamp.explicit_location
                        && goose_io::same_storage_location(&stamp.location, &record.location)
                });
            self.session.import_refreshed_table(
                &record.name,
                &src.session,
                record.sink_options.explicit_location,
            );
            self.remember_registration(&record);
        }
    }

    fn remember_registration(&mut self, record: &TableRecord) {
        self.memory_epoch = self.memory_epoch.wrapping_add(1);
        self.registrations.insert(
            record.name.clone(),
            RegistrationStamp {
                location: record.location.clone(),
                explicit_location: record.sink_options.explicit_location,
                revision: record.revision.clone(),
                registration: record.registration.clone(),
            },
        );
    }

    pub(crate) fn table_record(&self, name: &str) -> Option<TableRecord> {
        if let Some(schema) = self.session.view_schema(name) {
            return Some(TableRecord::new(
                name.into(),
                TableKind::View,
                String::new(),
                vec![],
                Registration::Other,
                schema,
            ));
        }
        let (name, source) = self.session.catalog().get_key_value(name)?;
        let stamp = self.registrations.get(name);
        let target = self.session.sink_target(name);
        let location = if let Some(stamp) = stamp {
            stamp.location.clone()
        } else if let Some(path) = self.session.registered_table_location(name) {
            path.to_owned()
        } else if let Some(iceberg) = source.as_any().downcast_ref::<IcebergTableSource>() {
            iceberg.table_location().to_owned()
        } else {
            "memory://".into()
        };
        let credentials = StorageCredentials::from_wire_entries(source.storage_credentials_wire())
            .unwrap_or_default()
            .with_location_policy(self.session.location_policy().clone());
        let mut record =
            TableRecord::from_source(name.clone(), location, source.as_ref(), credentials.clone());
        if self.session.external_locations(name).is_some() {
            record.registration = Registration::Other;
            record.external_credentials = Some(credentials);
            return Some(record);
        }
        if let Some(stamp) = stamp {
            record.revision.clone_from(&stamp.revision);
            record.registration.clone_from(&stamp.registration);
            if matches!(stamp.registration, Registration::Custom { .. }) {
                record.kind = TableKind::Custom;
            }
        }
        if let Some(target) = target {
            record.sink_options = target.options;
            if !target.partition_by.is_empty() {
                record.partition_by = target.partition_by;
            }
            if target.format == SinkFormat::Memory {
                record.kind = TableKind::Temp;
            } else if target.format.custom_driver().is_some() {
                record.kind = TableKind::Custom;
                if matches!(record.registration, Registration::Other) {
                    record.registration = Registration::Custom { credentials };
                }
            }
        }
        Some(record)
    }

    pub(crate) fn table_records(&self) -> BTreeMap<String, TableRecord> {
        self.session
            .catalog()
            .keys()
            .chain(self.session.views().map(|(name, _)| name))
            .filter_map(|name| self.table_record(name).map(|record| (name.clone(), record)))
            .collect()
    }

    pub(crate) fn can_distribute(
        &self,
        plan: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
    ) -> bool {
        self.can_distribute_with_session(plan, sink, &self.session)
    }

    pub(crate) fn can_distribute_with_session(
        &self,
        plan: &LogicalPlan,
        sink: Option<&goose_ir::SinkSpec>,
        session: &SessionContext,
    ) -> bool {
        if sink.is_some_and(|spec| {
            spec.format != SinkFormat::Memory && is_relative_local_sink(&spec.target_path)
        }) {
            return false;
        }
        fn is_distributable(
            plan: &LogicalPlan,
            effective: &std::collections::HashMap<String, Arc<dyn TableSource>>,
        ) -> bool {
            if let LogicalPlan::TableScan(spec) = plan {
                return effective
                    .get(&spec.table_name)
                    .is_some_and(|src| src.supports_distributed_scan());
            }
            plan.children()
                .into_iter()
                .all(|child| is_distributable(child, effective))
        }

        let effective = session.effective_catalog();
        is_distributable(plan, &effective)
    }
}

/// A sink without a location gets one from its catalog, which is never relative.
pub(super) fn is_relative_local_sink(location: &str) -> bool {
    !location.is_empty()
        && !goose_io::is_remote_uri(location)
        && goose_io::local_path_from_location(location).is_ok_and(|path| path.is_relative())
}

fn reject_stdin(location: &str) -> exn::Result<(), ControlError> {
    if goose_io::is_stdin_location(location) {
        exn::bail!(ControlError::invalid_sql(
            "Stdin cannot be registered as a table"
        ));
    }
    Ok(())
}

/// Thread-safe live catalog wrapping `SessionContext` plus rich metadata for
/// Parquet, Apache Iceberg v2/v3, Iceberg REST, and in-memory tables.
pub(crate) struct SessionPolicyOverlay<'a> {
    pub(crate) local_roots: &'a [PathBuf],
    pub(crate) excluded_local_roots: &'a [PathBuf],
    pub(crate) max_grant_mode: Option<goose_io::policy::GrantMode>,
    pub(crate) denied_local_roots: &'a [PathBuf],
    pub(crate) denied_remote_prefixes: &'a [String],
}

#[derive(Clone)]
pub struct ControlCatalog {
    state: Arc<RwLock<CatalogState>>,
}

impl ControlCatalog {
    pub fn new(config: ExecutionConfig) -> Self {
        Self::from_session(SessionContext::with_config(config))
    }

    pub(crate) fn from_session(session: SessionContext) -> Self {
        Self {
            state: Arc::new(RwLock::new(CatalogState {
                session,
                registrations: BTreeMap::new(),
                adhoc_epoch: 0,
                memory_epoch: 0,
            })),
        }
    }

    pub(crate) fn fork_with_global_context(&self, global: Arc<goose_ir::GlobalContext>) -> Self {
        let state = self.read_state();
        Self {
            state: Arc::new(RwLock::new(CatalogState {
                session: state.session.fork().with_global_context(global),
                registrations: state.registrations.clone(),
                adhoc_epoch: state.adhoc_epoch,
                memory_epoch: state.memory_epoch,
            })),
        }
    }

    pub(crate) fn fork_for_session(
        &self,
        baseline: Arc<goose_dataframe::internal::RuntimeContext>,
        overlay_policy: SessionPolicyOverlay<'_>,
        bootstrap: Option<&SessionContext>,
        server_session: bool,
    ) -> Self {
        let state = self.state.read();
        let mut policy = state.session.location_policy().clone();
        let restricted = if let goose_io::LocalPathPolicy::Confined { roots } = &mut policy.local {
            if !overlay_policy.excluded_local_roots.is_empty() {
                roots.retain(|root| {
                    let resolved = goose_io::LocalPathPolicy::resolve_path(root)
                        .unwrap_or_else(|_| root.clone());
                    !overlay_policy.excluded_local_roots.contains(&resolved)
                });
            }
            roots.extend_from_slice(overlay_policy.local_roots);
            true
        } else {
            false
        };
        if !overlay_policy.excluded_local_roots.is_empty() {
            policy.exclude_local_grant_roots(overlay_policy.excluded_local_roots);
        }
        if let Some(max_mode) = overlay_policy.max_grant_mode {
            policy.clamp_grants(max_mode);
        }
        policy.extend_denied_locations(
            overlay_policy.denied_local_roots,
            overlay_policy.denied_remote_prefixes,
        );
        let mut session = state
            .session
            .fork()
            .with_runtime_context(baseline)
            .with_restricted_runtime(server_session || restricted);
        session.set_location_policy(policy);
        let mut overlay = CatalogState {
            session,
            registrations: state.registrations.clone(),
            adhoc_epoch: state.adhoc_epoch,
            memory_epoch: state.memory_epoch,
        };
        if let Some(bootstrap) = bootstrap {
            let runtime = bootstrap.runtime_context();
            let declared = runtime.workspace();
            for name in bootstrap.catalog().keys() {
                if !overlay.session.catalog().contains_key(name) {
                    overlay.session.import_session_table(name, bootstrap);
                } else if declared.is_some_and(|spec| {
                    spec.tables.contains_key(name) || spec.views.contains_key(name)
                }) {
                    log::warn!(
                        "Workspace relation '{name}' is shadowed by existing shared catalog table; shared catalog takes precedence"
                    );
                }
            }
        }
        Self {
            state: Arc::new(RwLock::new(overlay)),
        }
    }

    pub fn with_location_policy(self, policy: goose_io::LocationPolicy) -> Self {
        self.state.write().session.set_location_policy(policy);
        self
    }

    pub fn location_policy(&self) -> goose_io::LocationPolicy {
        self.read_session().location_policy().clone()
    }

    fn check_read_location(&self, location: &str) -> exn::Result<(), ControlError> {
        reject_stdin(location)?;
        self.read_session()
            .location_policy()
            .check_read_path(location)
            .map_err(ControlError::from_io)
    }

    fn scope_credentials(&self, credentials: StorageCredentials) -> StorageCredentials {
        credentials.with_location_policy(self.location_policy())
    }

    pub fn set_stdin_available(&self, available: bool) {
        self.state.write().session.set_stdin_available(available);
    }

    pub fn read_session(&self) -> parking_lot::MappedRwLockReadGuard<'_, SessionContext> {
        parking_lot::RwLockReadGuard::map(self.state.read(), |s| &s.session)
    }

    pub fn clear_adhoc_sources(&self) {
        self.state.read().session.clear_adhoc_sources();
    }

    pub(crate) fn sync_adhoc_epoch(
        &self,
        epoch: u64,
        history: &RwLock<goose_dataframe::context::StorageRevisions>,
    ) -> exn::Result<(), ControlError> {
        let cursor = self.state.read().adhoc_epoch;
        if cursor >= epoch {
            return Ok(());
        }
        let staged = Self::from_session(self.read_session().registration_context());
        let changes = self.refresh_goose_readers(
            &staged,
            |location| {
                history.read().changed_since(cursor, |path| {
                    goose_io::same_storage_location(path, location)
                })
            },
            None,
        )?;
        self.install_storage_changes(&staged, changes, epoch);
        Ok(())
    }

    pub(crate) fn install_storage_changes(
        &self,
        staged: &Self,
        changes: crate::catalog_refresh::StorageChanges,
        epoch: u64,
    ) {
        let mut state = self.state.write();
        for name in changes.removed {
            state.session.unregister_table(&name);
            state.registrations.remove(&name);
        }
        state.session.clear_adhoc_sources();
        state.import_sources(staged, changes.records);
        state.adhoc_epoch = epoch;
        state.memory_epoch = state.memory_epoch.wrapping_add(1);
    }

    pub fn set_default_storage_credentials(&self, credentials: StorageCredentials) {
        self.state
            .write()
            .session
            .set_storage_credentials(credentials);
    }

    /// Registers a custom `TableSource` atomically into both the execution session and catalog
    /// metadata records so the two views never diverge.
    pub fn register_custom_table(
        &self,
        name: impl Into<String>,
        source: Arc<dyn TableSource>,
    ) -> TableRecord {
        let _context = self.read_session().global_context().enter();
        let name_s = name.into();
        let record = TableRecord::new(
            name_s.clone(),
            TableKind::Memory,
            "memory://".into(),
            vec![],
            Registration::Other,
            source.schema(),
        )
        .with_source_stats(source.as_ref());
        let mut state = self.state.write();
        state.session.register_table(name_s.clone(), source);
        state.remember_registration(&record);
        record
    }

    pub(crate) fn write_state(&self) -> parking_lot::RwLockWriteGuard<'_, CatalogState> {
        self.state.write()
    }

    pub(crate) fn read_state(&self) -> parking_lot::RwLockReadGuard<'_, CatalogState> {
        self.state.read()
    }

    pub fn execution_config(&self) -> ExecutionConfig {
        self.state.read().session.config().clone()
    }

    pub(crate) fn install_refreshed_sources(&self, staged: &Self, records: Vec<TableRecord>) {
        self.state.write().import_sources(staged, records);
    }

    pub fn list_tables(&self) -> Vec<TableRecord> {
        self.state.read().table_records().into_values().collect()
    }

    pub fn get_table(&self, name: &str) -> Option<TableRecord> {
        self.state.read().table_record(name)
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl ControlCatalog {
    pub fn with_session_mut_for_test<R>(&self, f: impl FnOnce(&mut SessionContext) -> R) -> R {
        let mut state = self.write_state();
        state.memory_epoch = state.memory_epoch.wrapping_add(1);
        f(&mut state.session)
    }
}
