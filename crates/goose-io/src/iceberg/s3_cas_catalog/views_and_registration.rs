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

//! View CRUD and generic dataset registration, property updates, write binding, and preflight.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_iceberg_catalog::CatalogTableEntry;
use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::GenericTablePointer;
use goose_iceberg_catalog::GenericTablePropertiesUpdate;
use goose_iceberg_catalog::LoadedGenericTable;
use goose_iceberg_catalog::LoadedView;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_ir::CasGenericCatalogBase;
use goose_ir::CasGenericCatalogWrite;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::StorageLocation;
use crate::credentials::StorageCredentials;
use crate::iceberg::ownership;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::build_ident;
use crate::iceberg::s3_cas_catalog::build_namespace;
use crate::iceberg::s3_cas_catalog::errors::is_view_not_found;
use crate::iceberg::s3_cas_catalog::errors::map_cas_error;

/// Parameters for [`S3CasCatalogAdapter::register_generic_table`].
pub struct GenericTableRegistration<'a> {
    pub format: &'a str,
    pub location: &'a str,
    pub credentials: StorageCredentials,
    pub origin: &'a WriteOriginWire,
}

impl S3CasCatalogAdapter {
    /// Creates a view as an ad-hoc writer. A table or view with the same name fails as already
    /// existing; declaring `goose.managed_by` requires [`Self::create_view_with_origin`] with a
    /// matching managed origin or override.
    pub fn create_view(
        &self,
        namespace: &[String],
        name: &str,
        request: CreateViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        self.create_view_with_origin(namespace, name, request, &WriteOriginWire::Adhoc)
    }

    /// Creates a view as `origin`, enforcing `goose.managed_by` ownership on the initial view
    /// properties so ad-hoc writers cannot squat managed view ownership.
    pub fn create_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        request: CreateViewRequest,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        goose_iceberg_catalog::check_managed_write(
            &ident.to_string(),
            &request.properties,
            &ownership::write_origin(origin),
        )
        .map_err(|err| ownership::catalog_error(&err))?;
        self.with_cas_err(|inner| inner.create_view(&ident, request))
    }

    /// Loads a view with its ETag, or `None` when no view has this name.
    pub fn load_view(
        &self,
        namespace: &[String],
        name: &str,
    ) -> exn::Result<Option<LoadedView>, IoError> {
        let ident = build_ident(namespace, name)?;
        match self.inner.load_view(&ident) {
            Ok(loaded) => {
                self.inner.resolve_object(&ident).map_err(map_cas_error)?;
                Ok(Some(loaded))
            }
            Err(err) if is_view_not_found(&err) => Ok(None),
            Err(err) => Err(map_cas_error(err)),
        }
    }

    /// Appends a new view version. An `expected_etag` that no longer matches is a conflict.
    pub fn replace_view(
        &self,
        namespace: &[String],
        name: &str,
        request: ReplaceViewRequest,
    ) -> exn::Result<LoadedView, IoError> {
        self.replace_view_with_origin(namespace, name, request, &WriteOriginWire::Adhoc)
    }

    pub fn replace_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        request: ReplaceViewRequest,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedView, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        let write_origin = ownership::write_origin(origin);
        if let Some(props) = &request.properties {
            goose_iceberg_catalog::check_managed_write(&ident.to_string(), props, &write_origin)
                .map_err(|err| ownership::catalog_error(&err))?;
        }
        self.with_cas_err(|inner| inner.replace_view_with_origin(&ident, request, &write_origin))
    }

    pub fn drop_view(&self, namespace: &[String], name: &str) -> exn::Result<(), IoError> {
        self.drop_view_with_origin(namespace, name, &WriteOriginWire::Adhoc)
    }

    pub fn drop_view_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        self.with_cas_err(|inner| {
            inner.drop_view_with_origin(&ident, &ownership::write_origin(origin))
        })
    }

    pub fn drop_view_if_match_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        tag: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.drop_view_if_match_with_origin(&ident, tag, &ownership::write_origin(origin))
        })
    }

    pub fn view_exists(&self, namespace: &[String], name: &str) -> exn::Result<bool, IoError> {
        let ident = build_ident(namespace, name)?;
        self.with_cas_err(|inner| inner.view_exists(&ident))
    }

    pub fn list_views(&self, namespace: &[String]) -> exn::Result<Vec<String>, IoError> {
        let ns = build_namespace(namespace)?;
        if !self.namespace_exists(namespace)? {
            return Ok(Vec::new());
        }
        let views = self.with_cas_err(|inner| inner.list_views(&ns))?;
        Ok(views.into_iter().map(|v| v.name).collect())
    }

    /// Lists `(namespace_levels, view_name)` across all namespaces in the warehouse.
    pub fn list_all_views(&self) -> exn::Result<Vec<(Vec<String>, String)>, IoError> {
        let mut out = Vec::new();
        for ns in self.registered_namespaces()? {
            for view in self.list_views(&ns)? {
                out.push((ns.clone(), view));
            }
        }
        Ok(out)
    }

    pub fn update_generic_table_properties_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: Option<&str>,
        updates: BTreeMap<String, String>,
        removals: &[String],
        origin: &WriteOriginWire,
    ) -> exn::Result<GenericTablePropertiesUpdate, IoError> {
        if let Some(reserved) = updates
            .keys()
            .chain(removals.iter())
            .find(|key| crate::dataset_layout::is_reserved_generic_table_property(key))
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot modify reserved catalog property '{reserved}'"
            )));
        }
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        self.with_cas_err(|inner| {
            inner.update_generic_table_properties_with_origin(
                &ident,
                expected_etag,
                updates,
                removals,
                &crate::governance::write_origin(origin),
            )
        })
    }

    pub fn rename_generic_table_with_origin(
        &self,
        from_namespace: &[String],
        from_name: &str,
        to_namespace: &[String],
        to_name: &str,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let from = build_ident(from_namespace, from_name)?;
        let to = build_ident(to_namespace, to_name)?;
        self.verify_s3_cas_write_support()?;
        if let Some(loaded) = self.load_generic_table(from_namespace, from_name)? {
            crate::governance::check_managed_write(
                &from.to_string(),
                &loaded.pointer.properties,
                origin,
            )?;
        }
        if from != to
            && (self.table_exists(to_namespace, to_name)?
                || self.view_exists(to_namespace, to_name)?)
        {
            exn::bail!(IoError::cas_conflict(format!(
                "Table or view '{to}' already exists in catalog"
            )));
        }
        let renamed = self.with_cas_err(|inner| {
            inner.rename_generic_table_with_origin(
                &from,
                &to,
                &crate::governance::write_origin(origin),
            )
        })?;
        self.unbury_if_unchanged(&to, &renamed.etag);
        Ok(renamed)
    }

    /// Registers an existing non-Iceberg dataset (`parquet`, `goose`, `csv`, `jsonl`, etc.) at
    /// `reg.location` into `_catalog/tables/<ns>/<table>.json` after verifying it is readable.
    pub fn register_generic_table(
        &self,
        namespace: &[String],
        name: &str,
        reg: GenericTableRegistration<'_>,
        registry: &crate::FormatRegistry,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        let ident = build_ident(namespace, name)?;
        let canonical = StorageLocation::parse(reg.location)?;
        self.check_not_catalog_metadata(&canonical)?;
        let normalized_format = reg.format.trim().to_ascii_lowercase();
        let effective_credentials =
            if reg.credentials.is_empty() && self.check_warehouse_child(&canonical).is_ok() {
                self.credentials.clone()
            } else {
                reg.credentials
            };
        let source = crate::open_with_format(
            name,
            canonical.as_str(),
            &normalized_format,
            &BTreeMap::new(),
            effective_credentials,
            registry,
        )?;
        let discovered_partitions = crate::source_partition_columns(source.as_ref());
        if let Some(existing) = self.load_generic_table(namespace, name)?
            && existing.pointer.format == normalized_format
            && canonical.matches(&existing.pointer.location)
        {
            crate::governance::check_managed_write(
                &ident.to_string(),
                &existing.pointer.properties,
                reg.origin,
            )?;
            return Ok(existing);
        }
        let mut properties = crate::governance::build_created_table_properties(
            &ident.to_string(),
            &BTreeMap::new(),
            reg.origin,
        )?;
        if let Some(encoded) =
            crate::dataset_layout::encode_cas_partition_columns(&discovered_partitions)
        {
            properties.insert(
                crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY.to_owned(),
                encoded,
            );
        }
        self.ensure_namespace_path(namespace)?;
        let pointer =
            GenericTablePointer::with_generated_uuid(normalized_format, canonical, properties)
                .map_err(map_cas_error)?;
        self.create_generic_table_with_origin(namespace, name, &pointer, reg.origin)
    }

    /// Binds a non-Iceberg `CREATE [OR REPLACE] TABLE` target against `_catalog/tables/`.
    pub fn bind_generic_write(
        &self,
        namespace: &[String],
        name: &str,
        location: &str,
        format: &str,
        replace: bool,
    ) -> exn::Result<CasGenericCatalogWrite, IoError> {
        let _ = build_ident(namespace, name)?;
        let canonical = StorageLocation::parse(location)?;
        self.check_warehouse_child(&canonical)?;
        if self.view_exists(namespace, name)? {
            exn::bail!(IoError::cas_conflict("View already exists"));
        }
        let existing = self.load_table_entry(namespace, name)?;
        if existing.is_none() && self.discover(namespace, name)?.is_some() {
            exn::bail!(IoError::invalid_sql(
                "REGISTER TABLE before writing a discovered Iceberg table"
            ));
        }
        let base = match existing {
            Some(CatalogTableEntry::Generic(loaded)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in catalog",
                        namespace.join(".")
                    )));
                }
                if loaded.pointer.format == format
                    && !canonical.same_generic_root(&loaded.pointer.location)
                {
                    exn::bail!(IoError::invalid_sql(
                        "CREATE OR REPLACE TABLE cannot change the location of a catalog table"
                    ));
                }
                Some(CasGenericCatalogBase {
                    etag: loaded.etag,
                    table_uuid: loaded.pointer.table_uuid,
                    format: loaded.pointer.format,
                    properties: loaded.pointer.properties,
                })
            }
            Some(CatalogTableEntry::Iceberg(_)) => {
                if !replace {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Table '{}.{name}' already exists in catalog",
                        namespace.join(".")
                    )));
                }
                exn::bail!(IoError::invalid_sql(format!(
                    "Cannot replace existing Iceberg table '{}.{name}' with format '{format}'; run DROP TABLE first",
                    namespace.join(".")
                )));
            }
            None => None,
        };
        Ok(CasGenericCatalogWrite {
            warehouse: self.warehouse.to_string(),
            namespace: namespace.to_vec(),
            name: name.to_owned(),
            base,
            is_dml_write: false,
        })
    }

    /// Validates `goose.managed_by` ownership and catalog revision before a generic CAS sink
    /// writes any data files.
    pub fn preflight_generic_sink(
        &self,
        bound: &CasGenericCatalogWrite,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        let ident = build_ident(&bound.namespace, &bound.name)?;
        let label = ident.to_string();
        let current = self.load_table_entry(&bound.namespace, &bound.name)?;
        if bound.is_dml_write {
            let Some(CatalogTableEntry::Generic(loaded)) = current else {
                exn::bail!(IoError::cas_conflict(format!(
                    "Catalog table '{label}' was dropped or replaced during write"
                )));
            };
            if let Some(base) = &bound.base
                && loaded.pointer.table_uuid != base.table_uuid
            {
                exn::bail!(IoError::cas_conflict(format!(
                    "Catalog table '{label}' was replaced during write"
                )));
            }
            crate::governance::check_managed_write(&label, &loaded.pointer.properties, origin)?;
            return Ok(());
        }
        if let Some(reserved) = table_properties
            .keys()
            .find(|key| crate::dataset_layout::is_reserved_generic_table_property(key))
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot modify reserved catalog property '{reserved}'"
            )));
        }
        match (&bound.base, current) {
            (None, None) => {
                let _ = crate::governance::build_created_table_properties(
                    &label,
                    table_properties,
                    origin,
                )?;
                Ok(())
            }
            (None, Some(_)) => Err(IoError::cas_conflict(format!(
                "Table '{label}' already exists in catalog"
            ))
            .into()),
            (Some(base), Some(CatalogTableEntry::Generic(loaded))) => {
                if loaded.etag != base.etag {
                    exn::bail!(IoError::cas_conflict(format!(
                        "Catalog table '{label}' changed since binding"
                    )));
                }
                let _ = crate::governance::build_replaced_table_properties(
                    &label,
                    &loaded.pointer.properties,
                    table_properties,
                    origin,
                )?;
                Ok(())
            }
            (Some(_), _) => Err(IoError::cas_conflict(format!(
                "Catalog table '{label}' changed since binding"
            ))
            .into()),
        }
    }

    /// Returns `true` only when no other catalog table pointer references `location` (or a nested
    /// or enclosing path). Fails closed (`false`) if catalog enumeration or pointer loading fails.
    pub(crate) fn is_location_exclusively_owned_by(
        &self,
        namespace: &[String],
        name: &str,
        location: &StorageLocation,
    ) -> bool {
        let Ok(tables) = self.list_all_tables() else {
            return false;
        };
        let unique: BTreeSet<(Vec<String>, String)> = tables.into_iter().collect();
        for (other_ns, other_name) in unique {
            if other_ns == namespace && other_name == name {
                continue;
            }
            let Ok(pointer) = self.load_table_pointer(&other_ns, &other_name) else {
                return false;
            };
            let Some((_, pointer)) = pointer else {
                continue;
            };
            let other = match &pointer {
                CatalogTablePointer::Generic(ptr) => ptr.location.as_str(),
                CatalogTablePointer::Iceberg(ptr) => ptr.metadata_location.as_str(),
            };
            if crate::same_storage_location(other, location.as_str()) {
                return false;
            }
            let Ok(other_loc) = StorageLocation::parse(other) else {
                return false;
            };
            if other_loc == *location
                || other_loc.relative_to(location).is_some()
                || location.relative_to(&other_loc).is_some()
            {
                return false;
            }
        }
        true
    }
}
