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

//! Authorized catalog listing, on-demand mounted table resolution, and maintenance entry points.

use std::collections::BTreeMap;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_io::TableSource;
use goose_io::mounts::MountKind;
use goose_io::mounts::MountSpec;
use serde::Serialize;

use super::ControlCatalog;
use super::TableKind;
use super::TableMaintenanceReport;
use super::TableRecord;
use crate::ControlError;
use crate::ControlPlane;
use crate::TableAccess;

/// Registered and attached tables visible to a coordinator or SQL session.
#[derive(Serialize)]
pub struct CatalogView {
    pub tables: Vec<TableRecord>,
    pub catalogs: BTreeMap<String, Vec<String>>,
}

pub(crate) struct ResolvedCatalogTable {
    pub mount_alias: Option<String>,
    pub record: TableRecord,
    pub source: Option<Arc<dyn TableSource>>,
    pub read_only: bool,
}

impl ResolvedCatalogTable {
    pub(crate) fn maintenance(self) -> exn::Result<TableMaintenanceReport, ControlError> {
        ControlCatalog::maintenance_report_for(self.record, self.source)
    }
}

impl ControlPlane {
    pub(crate) fn catalog_context(&self) -> Self {
        if self.overlay || self.baseline().tables.is_none() {
            self.clone()
        } else {
            self.session_overlay()
        }
    }

    /// Resolves table metadata on demand. Unavailable mounts remain listed with no tables.
    pub fn catalog_view(&self) -> CatalogView {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let control = self.catalog_context();
        let state = control.catalog.read_state();
        let mut session = state.session.fork();
        let mut tables = state.table_records();
        drop(state);
        if let Some(tenant) = &self.tenant {
            session.set_tenant(tenant.clone());
        }
        session.set_caller_identity(self.caller.clone());
        let mut catalogs: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let runtime = session.runtime_context();
        let mounts = runtime.mounts();
        tables.retain(|name, record| {
            let alias = session
                .runtime_mount_for_table(name)
                .map(|(m, _, _)| m.alias.as_str());
            control
                .authorize_table(TableAccess::Show, name, alias, Some(&record.location))
                .is_ok()
        });
        for mount in mounts.catalogs() {
            if control
                .authorize_table(
                    TableAccess::Show,
                    &mount.alias,
                    Some(&mount.alias),
                    Some(&mount.source),
                )
                .is_err()
            {
                continue;
            }
            let members = catalogs.entry(mount.alias.clone()).or_default();
            let entries = match session.list_mounted_tables(&mount.alias, None) {
                Ok(entries) => entries,
                Err(error) => {
                    log::warn!(
                        "Could not list mounted catalog '{}' ({}).",
                        mount.alias,
                        error.code
                    );
                    continue;
                }
            };
            for (table, namespace) in entries {
                if mounts.get(&mount.alias).is_none() {
                    let name = format!("{}.{namespace}.{table}", mount.alias);
                    if control
                        .authorize_table(
                            TableAccess::Show,
                            &name,
                            Some(&mount.alias),
                            Some(&mount.source),
                        )
                        .is_ok()
                    {
                        members.push(name);
                    }
                    continue;
                }
                let namespace =
                    Some(namespace.as_str()).filter(|&ns| is_rest_mount(mount) || ns != "default");
                match mounted_table(&control, &session, mount, namespace, &table) {
                    Ok(Some(entry)) => {
                        members.push(entry.record.name.clone());
                        tables
                            .entry(entry.record.name.clone())
                            .or_insert(entry.record);
                    }
                    Ok(None) => {}
                    Err(error)
                        if matches!(
                            error.code,
                            goose_ir::ErrorCode::TableNotFound | goose_ir::ErrorCode::AccessDenied
                        ) => {}
                    Err(error) => {
                        log::warn!(
                            "Could not inspect table in catalog '{}' ({}).",
                            mount.alias,
                            error.code
                        );
                    }
                }
            }
            members.sort_unstable();
            members.dedup();
        }
        CatalogView {
            tables: tables.into_values().collect(),
            catalogs,
        }
    }

    pub(crate) fn resolve_catalog_table(
        &self,
        name: &str,
    ) -> exn::Result<ResolvedCatalogTable, ControlError> {
        let _context = self.global.enter();
        let control = self.catalog_context();
        let state = control.catalog.read_state();
        if let Some(record) = state.table_record(name) {
            let alias = state
                .session
                .runtime_mount_for_table(name)
                .map(|(m, _, _)| m.alias.as_str());
            control.authorize_table(TableAccess::Show, name, alias, Some(&record.location))?;
            return Ok(ResolvedCatalogTable {
                mount_alias: alias.map(str::to_owned),
                source: state.session.catalog().get(&record.name).cloned(),
                read_only: record.kind == TableKind::View
                    || state.session.external_locations(name).is_some(),
                record,
            });
        }
        let mut session = state.session.fork();
        drop(state);
        if let Some(tenant) = &self.tenant {
            session.set_tenant(tenant.clone());
        }
        session.set_caller_identity(self.caller.clone());
        let runtime = session.runtime_context();
        let (mount, namespace, table) = if let Some((alias, rest)) = name.split_once('.') {
            if let Some(mount) = runtime.mounts().resolve(alias) {
                let (namespace, table) = rest
                    .rsplit_once('.')
                    .map_or((None, rest), |(n, t)| (Some(n), t));
                (Some(mount), namespace, table)
            } else if !rest.contains('.') {
                // Without a current database, the implicit catalog also accepts schema.table.
                let database = runtime.database().map_or_else(
                    || {
                        runtime
                            .mounts()
                            .catalogs()
                            .find(|m| runtime.mounts().get(&m.alias).is_none())
                    },
                    |name| runtime.mounts().resolve(name),
                );
                (database, Some(alias), rest)
            } else {
                (None, None, rest)
            }
        } else {
            (
                runtime
                    .database()
                    .and_then(|name| runtime.mounts().resolve(name)),
                runtime.namespace(),
                name,
            )
        };
        if let Some(mount) = mount {
            control.authorize_table(
                TableAccess::Show,
                name,
                Some(&mount.alias),
                Some(&mount.source),
            )?;
            let namespace = namespace.map(|ns| {
                if is_rest_mount(mount) {
                    ns.replace('.', "\u{1f}")
                } else {
                    ns.to_owned()
                }
            });
            if let Some(resolved) =
                mounted_table(&control, &session, mount, namespace.as_deref(), table)?
            {
                return Ok(resolved);
            }
        }
        exn::bail!(ControlError::table_not_found(format!(
            "Table '{name}' not found"
        )));
    }

    pub fn catalog_maintenance(
        &self,
        name: &str,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let _context = self.global.enter();
        self.resolve_catalog_table(name)?.maintenance()
    }

    pub fn describe_catalog_table(
        &self,
        name: &str,
    ) -> exn::Result<(TableRecord, TableMaintenanceReport), ControlError> {
        let _context = self.global.enter();
        let table = self.resolve_catalog_table(name)?;
        let record = table.record.clone();
        Ok((record, table.maintenance()?))
    }
}

fn is_rest_mount(mount: &MountSpec) -> bool {
    mount.kind == MountKind::IcebergRest
}

fn mounted_table(
    control: &ControlPlane,
    session: &SessionContext,
    mount: &MountSpec,
    namespace: Option<&str>,
    table: &str,
) -> exn::Result<Option<ResolvedCatalogTable>, ControlError> {
    let namespace = if is_rest_mount(mount) || mount.kind == MountKind::Iceberg {
        Some(namespace.unwrap_or("default"))
    } else if mount.kind == MountKind::Sample {
        namespace.filter(|&ns| ns != "main" && ns != "default")
    } else {
        namespace
    };
    let rest_namespace = if let Some(ns) = namespace {
        format!("{}\x1f{ns}", mount.alias)
    } else {
        mount.alias.clone()
    };
    let name = format!("{}.{table}", rest_namespace.replace('\x1f', "."));
    control.authorize_table(
        TableAccess::Show,
        &name,
        Some(&mount.alias),
        Some(&mount.source),
    )?;
    let Some(resolved) = session
        .inspect_mount_table(&mount.alias, namespace, table, &name)
        .map_err(ControlError::from_io)?
    else {
        return Ok(None);
    };
    control.authorize_table(
        TableAccess::Show,
        &name,
        Some(&mount.alias),
        Some(&resolved.location),
    )?;
    Ok(Some(ResolvedCatalogTable {
        mount_alias: Some(mount.alias.clone()),
        source: Some(resolved.source.clone()),
        record: TableRecord::from_mounted_table(name, rest_namespace, mount, resolved),
        read_only: mount.read_only,
    }))
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl ControlPlane {
    pub fn resolve_catalog_table_error_for_test(
        &self,
        name: &str,
    ) -> exn::Result<(), ControlError> {
        self.resolve_catalog_table(name).map(|_| ())
    }
}
