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

//! Authoritative Iceberg catalog/mount/source target resolution shared across
//! `CLONE`, row-level DML (`DELETE`/`UPDATE`/`MERGE`), `OPTIMIZE`, `ALTER`,
//! and read-only metadata/time-travel/diff scans.

use std::sync::Arc;

use goose_io::IoError;
use goose_io::credentials::StorageCredentials;
use goose_ir::SinkFormat;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::iceberg::CatalogTableTarget;
use goose_lakehouse::iceberg::rest_table::RestTable;
use goose_lakehouse::iceberg::rest_table::StorageCredentialsRestExt as _;
use goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_lakehouse::mounts::MountKind;
use goose_vector::TableSource;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::runtime::MountedRelation;
use crate::context::runtime::location_within_directory;

/// Resolution contract for [`SessionContext::resolve_iceberg_target`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum IcebergTargetMode<'a> {
    ReadClone,
    WriteDml { require_write: bool, op: &'a str },
    MaintainOptimize,
}

impl IcebergTargetMode<'_> {
    const fn requires_mutation(self) -> bool {
        matches!(
            self,
            Self::WriteDml {
                require_write: true,
                ..
            } | Self::MaintainOptimize
        )
    }
}

/// Raw Iceberg storage descriptors projected from `TableStorage::Iceberg` without downcasting.
struct IcebergStorageInfo<'a> {
    location: &'a str,
    metadata_location: Option<&'a str>,
    active_snapshot_id: Option<i64>,
    current_snapshot_id: Option<i64>,
}

/// Converged resolved Iceberg target returned by [`SessionContext::resolve_iceberg_target`].
#[derive(Clone, Debug)]
pub(crate) struct ResolvedIcebergTarget {
    pub location: String,
    pub metadata_location: Option<String>,
    pub credentials: StorageCredentials,
    pub catalog: Option<CatalogTableTarget>,
    pub catalog_write: Option<IcebergCatalogWrite>,
    pub pinned_snapshot_id: Option<i64>,
}

/// Raw catalog entry loaded from an S3-CAS or Iceberg REST mount before policy/boundary checks.
pub(crate) enum LoadedCatalogBackend {
    S3Cas {
        credentials: StorageCredentials,
        target: S3CasTableTarget,
        owner: Option<String>,
    },
    Rest {
        rest: RestTable,
        grants: StorageCredentials,
    },
}

pub(crate) struct LoadedCatalogEntry {
    pub location: String,
    pub metadata_location: String,
    pub binding: IcebergCatalogWrite,
    pub backend: LoadedCatalogBackend,
}

impl SessionContext {
    /// Loads a table entry from an attached S3-CAS or Iceberg REST catalog mount.
    pub(crate) fn load_iceberg_catalog_entry(
        &self,
        mounted: &MountedRelation<'_>,
    ) -> exn::Result<Option<LoadedCatalogEntry>, IoError> {
        let mount = mounted.mount;
        if mount.kind == MountKind::IcebergRest {
            for id in mounted.read_table_ids() {
                let rest = self.rest_table(mount, Some(&id.namespace), &id.name)?;
                if let Some(loaded) = rest.load()? {
                    let binding = rest.bind(Some(&loaded));
                    return Ok(Some(LoadedCatalogEntry {
                        location: loaded.metadata.location,
                        metadata_location: loaded.metadata_location,
                        binding,
                        backend: LoadedCatalogBackend::Rest {
                            rest,
                            grants: loaded.credentials,
                        },
                    }));
                }
            }
            return Ok(None);
        }
        let credentials = self.mount_credentials(mount, &mount.source)?;
        let catalog = S3CasCatalogAdapter::open_for_global(
            self.global_context(),
            &mount.source,
            credentials.clone(),
        )?;
        for id in mounted.read_table_ids() {
            let Some(loaded) = catalog.load_table(&id.namespace, &id.name)? else {
                continue;
            };
            let location = loaded
                .metadata
                .json()
                .get("location")
                .and_then(|v| v.as_str())
                .ok_or_else(|| IoError::data_corruption("Iceberg table metadata has no location"))?
                .to_owned();
            let owner = loaded
                .metadata
                .json()
                .pointer("/properties/goose.managed_by")
                .and_then(|o| o.as_str())
                .map(str::to_owned);
            let metadata_location = loaded.pointer.metadata_location;
            let warehouse = catalog.warehouse().to_owned();
            let binding = IcebergCatalogWrite {
                kind: IcebergCatalogKind::S3Cas,
                warehouse: warehouse.clone(),
                namespace: id.namespace.clone(),
                name: id.name.clone(),
                base: Some((loaded.etag, metadata_location.clone())),
            };
            return Ok(Some(LoadedCatalogEntry {
                location,
                metadata_location,
                binding,
                backend: LoadedCatalogBackend::S3Cas {
                    credentials,
                    target: S3CasTableTarget {
                        warehouse,
                        namespace: id.namespace,
                        name: id.name,
                    },
                    owner,
                },
            }));
        }
        Ok(None)
    }

    /// Resolves a registered or mounted table by name, enforces read policy, verifies it is an
    /// Iceberg table (failing with `on_unsupported(format_name)` otherwise), and invokes `f`
    /// with the downcast source. Returns `Ok(None)` when no registered or mounted table matches
    /// `name`.
    pub(crate) fn with_iceberg_source_checked<T>(
        &self,
        name: &str,
        on_unsupported: impl FnOnce(&str) -> String,
        f: impl FnOnce(&IcebergTableSource) -> exn::Result<T, IoError>,
    ) -> exn::Result<Option<T>, IoError> {
        let (source, is_registered) = match self.registered_source(name) {
            Some(source) => (source, true),
            None => match self.mounted_table(name)? {
                Some(source) => (source, false),
                None => {
                    if self.view_schema(name).is_some() {
                        exn::bail!(IoError::invalid_sql(on_unsupported("view")));
                    }
                    return Ok(None);
                }
            },
        };
        self.check_registered_source_policy(name, source.as_ref())?;
        if is_registered && let Some(filter) = &self.catalog_filter {
            let alias = self
                .runtime_mount_for_table(name)
                .map(|m| m.mount.alias.as_str());
            let canonical = self.resolve_registered_key(name);
            let reg_loc = self.registered_table_location(canonical.unwrap_or(name));
            for candidate in std::iter::once(name).chain(canonical) {
                if !filter(candidate, alias, reg_loc, true) {
                    exn::bail!(IoError::access_denied("Table access denied"));
                }
                if let goose_vector::source::TableStorage::Iceberg {
                    location,
                    metadata_location,
                    ..
                } = source.storage()
                {
                    let meta_loc = metadata_location.unwrap_or(location);
                    if !filter(candidate, alias, Some(meta_loc), true)
                        || !filter(candidate, alias, Some(location), true)
                    {
                        exn::bail!(IoError::access_denied("Table access denied"));
                    }
                }
            }
        }
        let iceberg = source
            .as_any()
            .downcast_ref::<IcebergTableSource>()
            .ok_or_else(|| {
                IoError::invalid_sql(on_unsupported(goose_io::source_format_name(
                    source.as_ref(),
                )))
            })?;
        f(iceberg).map(Some)
    }

    /// Resolves a named or ad-hoc Iceberg table for `CLONE`, row-level DML, or `OPTIMIZE` with
    /// uniform precedence (`registered_source` -> `runtime_mount_for_table` -> ad-hoc URI),
    /// mount-boundary enforcement, table-boundary validation, and delegated mount credentials.
    pub(crate) fn resolve_iceberg_target(
        &self,
        name: &str,
        mode: IcebergTargetMode<'_>,
    ) -> exn::Result<Option<ResolvedIcebergTarget>, DataFrameError> {
        let _context = self.enter_context();
        let io = DataFrameError::from_io;

        // Built-in metadata views (system.*, information_schema.*).
        if matches!(mode, IcebergTargetMode::MaintainOptimize)
            && crate::context::is_builtin_metadata_table(name)
            && crate::context::information_schema::InformationView::named(name).is_some()
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "View '{name}' does not support OPTIMIZE"
            )));
        }

        // Match SELECT / CLONE / DROP / ALTER precedence: session-registered tables shadow mounts.
        if let Some(source) = self.registered_source(name) {
            return self.resolve_iceberg_source_target(name, source, true, mode);
        }

        if matches!(mode, IcebergTargetMode::MaintainOptimize) && self.view_schema(name).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "View '{name}' does not support OPTIMIZE"
            )));
        }

        if let Some(mounted) = self.runtime_mount_for_table(name) {
            let mount = mounted.mount;
            if matches!(mode, IcebergTargetMode::ReadClone) {
                self.check_clone_filter(name, Some(&mount.alias), &mount.source)?;
            }
            mount.check_caller(self.caller.as_ref()).map_err(io)?;
            if mount.read_only {
                match mode {
                    IcebergTargetMode::WriteDml {
                        require_write: true,
                        ..
                    } => {
                        exn::bail!(DataFrameError::access_denied(format!(
                            "Cannot write into read-only catalog '{}'",
                            mount.alias
                        )));
                    }
                    IcebergTargetMode::MaintainOptimize => {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Cannot optimize a read-only mount"
                        ));
                    }
                    _ => {}
                }
            }
            match mount.kind {
                MountKind::Iceberg => {
                    let Some(entry) = self.load_iceberg_catalog_entry(&mounted).map_err(io)? else {
                        let credentials =
                            self.mount_credentials(mount, &mount.source).map_err(io)?;
                        let catalog = S3CasCatalogAdapter::open_for_global(
                            self.global_context(),
                            &mount.source,
                            credentials,
                        )
                        .map_err(io)?;
                        for id in mounted.read_table_ids() {
                            if let Some(CatalogTableEntry::Generic(loaded)) = catalog
                                .load_table_entry(&id.namespace, &id.name)
                                .map_err(io)?
                            {
                                return Err(unsupported_format_error(
                                    name,
                                    &loaded.pointer.format,
                                    mode,
                                )
                                .into());
                            }
                            if matches!(mode, IcebergTargetMode::MaintainOptimize)
                                && catalog.view_exists(&id.namespace, &id.name).map_err(io)?
                            {
                                exn::bail!(DataFrameError::invalid_sql(format!(
                                    "View '{name}' does not support OPTIMIZE"
                                )));
                            }
                        }
                        return Ok(None);
                    };
                    let LoadedCatalogBackend::S3Cas {
                        credentials,
                        target,
                        owner,
                    } = entry.backend
                    else {
                        unreachable!("S3-CAS mount yields S3Cas backend");
                    };
                    if mode.requires_mutation() {
                        self.check_owner(name, owner.as_deref()).map_err(io)?;
                    }
                    let location = entry.location.trim_end_matches('/').to_owned();
                    let metadata_location = entry.metadata_location;
                    if matches!(mode, IcebergTargetMode::ReadClone) {
                        self.check_clone_filter(name, Some(&mount.alias), &metadata_location)?;
                        self.check_clone_filter(name, Some(&mount.alias), &location)?;
                    }
                    if !location_within_directory(&mount.source, &location) {
                        let msg = if matches!(mode, IcebergTargetMode::ReadClone) {
                            "Source table location is outside its Iceberg mount"
                        } else {
                            "Table location is outside its Iceberg mount"
                        };
                        exn::bail!(DataFrameError::access_denied(msg));
                    }
                    self.validate_target_policy(
                        &location,
                        Some(&metadata_location),
                        &credentials,
                        mode,
                    )?;
                    return Ok(Some(ResolvedIcebergTarget {
                        location,
                        metadata_location: Some(metadata_location),
                        credentials,
                        catalog: Some(CatalogTableTarget::S3Cas(target)),
                        catalog_write: Some(entry.binding),
                        pinned_snapshot_id: None,
                    }));
                }
                MountKind::IcebergRest => {
                    if mode.requires_mutation() {
                        self.catalog_mutation(name, &mounted, None).map_err(io)?;
                    }
                    let Some(entry) = self.load_iceberg_catalog_entry(&mounted).map_err(io)? else {
                        if matches!(mode, IcebergTargetMode::MaintainOptimize)
                            && let Some(store) = self.view_store(mount).map_err(io)?
                        {
                            for id in mounted.read_table_ids() {
                                if store
                                    .load(self.global_context(), &id)
                                    .map_err(io)?
                                    .is_some()
                                {
                                    exn::bail!(DataFrameError::invalid_sql(format!(
                                        "View '{name}' does not support OPTIMIZE"
                                    )));
                                }
                            }
                        }
                        return Ok(None);
                    };
                    let LoadedCatalogBackend::Rest { rest, grants } = entry.backend else {
                        unreachable!("IcebergRest mount yields Rest backend");
                    };
                    let location = entry.location.trim_end_matches('/').to_owned();
                    let metadata_location = entry.metadata_location;
                    if matches!(mode, IcebergTargetMode::ReadClone) {
                        self.check_clone_filter(name, Some(&mount.alias), &metadata_location)?;
                        self.check_clone_filter(name, Some(&mount.alias), &location)?;
                        self.location_policy()
                            .check_read_path(&metadata_location)
                            .map_err(io)?;
                    }
                    let mut credentials = self
                        .rest_credentials(mount, &location, grants)
                        .map_err(io)?;
                    if !matches!(mode, IcebergTargetMode::ReadClone) {
                        credentials = credentials.with_table_publisher(rest.clone());
                    }
                    self.validate_target_policy(
                        &location,
                        Some(&metadata_location),
                        &credentials,
                        mode,
                    )?;
                    return Ok(Some(ResolvedIcebergTarget {
                        location,
                        metadata_location: Some(metadata_location),
                        credentials,
                        catalog: Some(CatalogTableTarget::Rest(Box::new(rest))),
                        catalog_write: Some(entry.binding),
                        pinned_snapshot_id: None,
                    }));
                }
                MountKind::Directory => {
                    let source = if matches!(mode, IcebergTargetMode::ReadClone) {
                        self.mounted_table(name).map_err(io)?
                    } else {
                        self.inspect_mount_table_parts(
                            &mount.alias,
                            mounted.namespace.as_deref(),
                            &mounted.table,
                            name,
                        )
                        .map_err(io)?
                        .map(|resolved| resolved.source)
                    };
                    let Some(source) = source else {
                        return Ok(None);
                    };
                    let iceberg = self.require_iceberg_storage(name, source.as_ref(), mode)?;
                    let table_loc = iceberg.location.to_owned();
                    let meta_loc = iceberg
                        .metadata_location
                        .unwrap_or(iceberg.location)
                        .to_owned();
                    if matches!(mode, IcebergTargetMode::ReadClone) {
                        self.check_clone_filter(name, Some(&mount.alias), &meta_loc)?;
                        self.check_clone_filter(name, Some(&mount.alias), &table_loc)?;
                        if !location_within_directory(&mount.source, &meta_loc)
                            || !location_within_directory(&mount.source, &table_loc)
                        {
                            exn::bail!(DataFrameError::access_denied(
                                "Source table location is outside its directory mount"
                            ));
                        }
                    } else if !location_within_directory(&mount.source, &table_loc) {
                        exn::bail!(DataFrameError::access_denied(
                            "Table location is outside its directory mount"
                        ));
                    }
                    let cred_loc = if matches!(mode, IcebergTargetMode::ReadClone) {
                        &meta_loc
                    } else {
                        &table_loc
                    };
                    let credentials = self.mount_credentials(mount, cred_loc).map_err(io)?;
                    self.validate_target_policy(
                        &table_loc,
                        matches!(mode, IcebergTargetMode::ReadClone).then_some(meta_loc.as_str()),
                        &credentials,
                        mode,
                    )?;
                    return Ok(Some(ResolvedIcebergTarget {
                        location: table_loc,
                        metadata_location: matches!(mode, IcebergTargetMode::ReadClone)
                            .then_some(meta_loc),
                        credentials,
                        catalog: None,
                        catalog_write: None,
                        pinned_snapshot_id: None,
                    }));
                }
                MountKind::Sample => {
                    let Some(resolved) = self
                        .inspect_mount_table_parts(
                            &mount.alias,
                            mounted.namespace.as_deref(),
                            &mounted.table,
                            name,
                        )
                        .map_err(io)?
                    else {
                        return Ok(None);
                    };
                    let _ = self.require_iceberg_storage(name, resolved.source.as_ref(), mode)?;
                    return Ok(None);
                }
            }
        }

        if !matches!(mode, IcebergTargetMode::MaintainOptimize)
            && let Some(source) = self.resolve_adhoc_uri_source_checked(name).map_err(io)?
        {
            return self.resolve_iceberg_source_target(name, source, false, mode);
        }
        Ok(None)
    }

    fn resolve_iceberg_source_target(
        &self,
        name: &str,
        source: Arc<dyn TableSource>,
        registered: bool,
        mode: IcebergTargetMode<'_>,
    ) -> exn::Result<Option<ResolvedIcebergTarget>, DataFrameError> {
        let io = DataFrameError::from_io;
        if registered
            && let Some(target) = self
                .registered_target(name)
                .filter(|t| t.format != SinkFormat::Iceberg)
        {
            let src_fmt = goose_io::source_format_name(source.as_ref());
            let fmt = if src_fmt == "external" {
                target.format.as_str()
            } else {
                src_fmt
            };
            return Err(unsupported_format_error(name, fmt, mode).into());
        }
        let iceberg = self.require_iceberg_storage(name, source.as_ref(), mode)?;
        if registered && self.registered_target(name).is_none() {
            match mode {
                IcebergTargetMode::WriteDml {
                    require_write: true,
                    op,
                } => {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Row-level {op} requires a writable Iceberg table"
                    )));
                }
                IcebergTargetMode::MaintainOptimize => {
                    exn::bail!(DataFrameError::invalid_sql(
                        "OPTIMIZE requires a writable Iceberg table root"
                    ));
                }
                _ => {}
            }
        }
        let table_loc = iceberg.location.to_owned();
        let meta_loc = iceberg
            .metadata_location
            .unwrap_or(iceberg.location)
            .to_owned();
        if matches!(mode, IcebergTargetMode::ReadClone)
            && let Some(filter) = &self.catalog_filter
        {
            let canonical = self.resolve_registered_key(name);
            for candidate in std::iter::once(name).chain(canonical) {
                if !filter(candidate, None, Some(&meta_loc), true)
                    || !filter(candidate, None, Some(&table_loc), true)
                {
                    exn::bail!(DataFrameError::access_denied("Table access denied"));
                }
            }
        }
        // When a registered table belongs to a directory mount, keep the mount's boundary
        // and delegated/mount credentials instead of falling back to wire entries.
        let dir_mount = registered
            .then(|| self.sink_mount(name))
            .flatten()
            .and_then(|alias| self.runtime.mounts().resolve(&alias))
            .filter(|mount| mount.kind == MountKind::Directory);
        let credentials = if let Some(mount) = dir_mount {
            mount.check_caller(self.caller.as_ref()).map_err(io)?;
            if mount.read_only {
                match mode {
                    IcebergTargetMode::WriteDml {
                        require_write: true,
                        ..
                    } => {
                        exn::bail!(DataFrameError::access_denied(format!(
                            "Cannot write into read-only catalog '{}'",
                            mount.alias
                        )));
                    }
                    IcebergTargetMode::MaintainOptimize => {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Cannot optimize a read-only mount"
                        ));
                    }
                    _ => {}
                }
            }
            if !location_within_directory(&mount.source, &table_loc) {
                let msg = if matches!(mode, IcebergTargetMode::ReadClone) {
                    "Source table location is outside its directory mount"
                } else {
                    "Table location is outside its directory mount"
                };
                exn::bail!(DataFrameError::access_denied(msg));
            }
            let cred_loc = if matches!(mode, IcebergTargetMode::ReadClone) {
                &meta_loc
            } else {
                &table_loc
            };
            self.mount_credentials(mount, cred_loc).map_err(io)?
        } else {
            let wire_creds =
                StorageCredentials::from_wire_entries(source.storage_credentials_wire())
                    .map_err(io)?
                    .with_location_policy(self.location_policy().clone());
            if wire_creds.is_empty() {
                let cred_loc = if matches!(mode, IcebergTargetMode::ReadClone) {
                    &meta_loc
                } else {
                    &table_loc
                };
                self.credentials_for_location(cred_loc).map_err(io)?
            } else {
                wire_creds
            }
        };
        let pinned_snapshot_id = matches!(mode, IcebergTargetMode::ReadClone)
            .then(|| {
                iceberg.active_snapshot_id.filter(|_| {
                    iceberg.metadata_location.is_none()
                        || iceberg.active_snapshot_id != iceberg.current_snapshot_id
                })
            })
            .flatten();
        self.validate_target_policy(
            &table_loc,
            matches!(mode, IcebergTargetMode::ReadClone).then_some(meta_loc.as_str()),
            &credentials,
            mode,
        )?;
        Ok(Some(ResolvedIcebergTarget {
            location: table_loc,
            metadata_location: matches!(mode, IcebergTargetMode::ReadClone).then_some(meta_loc),
            credentials,
            catalog: None,
            catalog_write: None,
            pinned_snapshot_id,
        }))
    }

    fn require_iceberg_storage<'a>(
        &self,
        name: &str,
        source: &'a dyn TableSource,
        mode: IcebergTargetMode<'_>,
    ) -> exn::Result<IcebergStorageInfo<'a>, DataFrameError> {
        if let goose_vector::source::TableStorage::Iceberg {
            location,
            metadata_location,
            active_snapshot_id,
            current_snapshot_id,
            ..
        } = source.storage()
        {
            return Ok(IcebergStorageInfo {
                location,
                metadata_location,
                active_snapshot_id,
                current_snapshot_id,
            });
        }
        let fmt = goose_io::source_format_name(source);
        Err(unsupported_format_error(name, fmt, mode).into())
    }

    fn check_clone_filter(
        &self,
        name: &str,
        mount_alias: Option<&str>,
        path: &str,
    ) -> exn::Result<(), DataFrameError> {
        if self
            .catalog_filter
            .as_ref()
            .is_some_and(|filter| !filter(name, mount_alias, Some(path), true))
        {
            exn::bail!(DataFrameError::access_denied("Table access denied"));
        }
        Ok(())
    }

    fn validate_target_policy(
        &self,
        location: &str,
        metadata_location: Option<&str>,
        credentials: &StorageCredentials,
        mode: IcebergTargetMode<'_>,
    ) -> exn::Result<(), DataFrameError> {
        let io = DataFrameError::from_io;
        match mode {
            IcebergTargetMode::ReadClone => {
                if let Some(meta) = metadata_location {
                    credentials
                        .location_policy()
                        .check_read_path(meta)
                        .map_err(io)?;
                }
                credentials
                    .location_policy()
                    .check_read_path(location)
                    .map_err(io)?;
            }
            IcebergTargetMode::WriteDml {
                require_write: true,
                ..
            } => {
                self.validate_write_location(location)?;
                self.validate_table_boundary(location).map_err(io)?;
                credentials
                    .location_policy()
                    .check_write_path(location)
                    .map_err(io)?;
            }
            IcebergTargetMode::WriteDml {
                require_write: false,
                ..
            } => {}
            IcebergTargetMode::MaintainOptimize => {
                self.validate_maintain_location(location)?;
                self.validate_table_boundary(location).map_err(io)?;
                credentials
                    .location_policy()
                    .check_maintain_path(location)
                    .map_err(io)?;
            }
        }
        Ok(())
    }
}

fn unsupported_format_error(name: &str, fmt: &str, mode: IcebergTargetMode<'_>) -> DataFrameError {
    match mode {
        IcebergTargetMode::ReadClone => DataFrameError::invalid_sql(format!(
            "Table '{name}' (format '{fmt}') does not support CLONE"
        )),
        IcebergTargetMode::WriteDml { op, .. } => DataFrameError::invalid_sql(format!(
            "Table '{name}' (format '{fmt}') does not support row-level {op}"
        )),
        IcebergTargetMode::MaintainOptimize => DataFrameError::invalid_sql(format!(
            "Table '{name}' (format '{fmt}') does not support OPTIMIZE"
        )),
    }
}
