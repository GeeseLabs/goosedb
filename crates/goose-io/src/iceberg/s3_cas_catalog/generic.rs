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

//! Generic (non-Iceberg) table pointers: conditional publication with a settled outcome, and
//! drops that delete only files the table owns.

use std::collections::BTreeMap;

use goose_iceberg_catalog::CatalogTablePointer;
use goose_iceberg_catalog::GenericTablePointer;
use goose_iceberg_catalog::LoadedGenericTable;
use goose_iceberg_catalog::s3_cas::TableIdent;
use goose_ir::CasGenericCatalogWrite;
use goose_ir::ErrorCode;
use goose_ir::WriteOriginWire;

use crate::CommitOutcome;
use crate::IoError;
use crate::PurgeOutcome;
use crate::StorageLocation;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::build_ident;
use crate::iceberg::s3_cas_catalog::errors::ensure_commit_unknown;
use crate::iceberg::s3_cas_catalog::errors::is_table_not_found;
use crate::iceberg::s3_cas_catalog::map_cas_error;
use crate::iceberg::s3_cas_catalog::schema_to_generic_column_specs;
use crate::location::DatasetInventory;

/// Reserved catalog pointer property recording that the table directory was allocated and is
/// exclusively managed by the catalog (never set on `REGISTER` or explicit `LOCATION` tables).
pub const CAS_MANAGED_LOCATION_PROPERTY: &str = "goose.catalog.managed_location";

/// Returns whether a generic catalog table pointer records catalog-managed directory ownership.
pub(crate) fn pointer_has_managed_location(properties: &BTreeMap<String, String>) -> bool {
    properties
        .get(CAS_MANAGED_LOCATION_PROPERTY)
        .is_some_and(|value| value == "true")
}

impl S3CasCatalogAdapter {
    pub fn create_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        pointer: &GenericTablePointer,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        self.create_generic_table_outcome(namespace, name, pointer, origin)
            .into_result()
    }

    /// Creates a generic table, and on an error decides whether the pointer was published.
    pub fn create_generic_table_outcome(
        &self,
        namespace: &[String],
        name: &str,
        pointer: &GenericTablePointer,
        origin: &WriteOriginWire,
    ) -> CommitOutcome<LoadedGenericTable> {
        let ident = match self.writable_ident(namespace, name) {
            Ok(ident) => ident,
            Err(error) => return CommitOutcome::NotCommitted(error),
        };
        let before = self.pointer_write_count(&ident);
        let created = self.with_cas_err(|inner| {
            inner.create_generic_table_with_origin(
                &ident,
                pointer,
                &crate::governance::write_origin(origin),
            )
        });
        let pointer_attempted = self.pointer_write_count(&ident) != before;
        let outcome = match created {
            Ok(table) => CommitOutcome::Committed(table),
            Err(error) => {
                self.settle_generic(&ident, pointer, None, true, pointer_attempted, error)
            }
        };
        if let CommitOutcome::Committed(table) = &outcome {
            self.unbury_if_unchanged(&ident, &table.etag);
        }
        outcome
    }

    pub fn replace_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: &str,
        next: &GenericTablePointer,
        origin: &WriteOriginWire,
    ) -> exn::Result<LoadedGenericTable, IoError> {
        self.replace_generic_table_outcome(namespace, name, expected_etag, next, false, origin)
            .into_result()
    }

    /// Replaces a generic table, and on an error decides whether the pointer was published.
    /// `unique_location` states that no other writer can publish the location of `next`, so
    /// finding it in the catalog proves the write.
    pub fn replace_generic_table_outcome(
        &self,
        namespace: &[String],
        name: &str,
        expected_etag: &str,
        next: &GenericTablePointer,
        unique_location: bool,
        origin: &WriteOriginWire,
    ) -> CommitOutcome<LoadedGenericTable> {
        let ident = match self.writable_ident(namespace, name) {
            Ok(ident) => ident,
            Err(error) => return CommitOutcome::NotCommitted(error),
        };
        let before = self.pointer_write_count(&ident);
        let replaced = self.with_cas_err(|inner| {
            inner.replace_generic_table_with_origin(
                &ident,
                expected_etag,
                next,
                &crate::governance::write_origin(origin),
            )
        });
        let pointer_attempted = self.pointer_write_count(&ident) != before;
        match replaced {
            Ok(table) => CommitOutcome::Committed(table),
            Err(error) => self.settle_generic(
                &ident,
                next,
                Some(expected_etag),
                unique_location,
                pointer_attempted,
                error,
            ),
        }
    }

    fn writable_ident(&self, namespace: &[String], name: &str) -> exn::Result<TableIdent, IoError> {
        let ident = build_ident(namespace, name)?;
        self.verify_s3_cas_write_support()?;
        Ok(ident)
    }

    /// Decides a failed pointer write by reading the pointer again. A repeated request can fail
    /// its condition because the first copy took effect, and a lost response says nothing.
    fn settle_generic(
        &self,
        ident: &TableIdent,
        intended: &GenericTablePointer,
        expected_etag: Option<&str>,
        unique: bool,
        pointer_attempted: bool,
        error: exn::Exn<IoError>,
    ) -> CommitOutcome<LoadedGenericTable> {
        if !pointer_attempted {
            let error = if error.code == ErrorCode::CommitUnknown {
                let detail = error.message.clone();
                error.raise(IoError::internal(detail))
            } else {
                error
            };
            return CommitOutcome::NotCommitted(error);
        }
        let conflict = error.code == ErrorCode::CasConflict;
        let current = match self.inner.load_table_pointer(ident) {
            Ok(current) => Some(current),
            Err(err) if is_table_not_found(&err) => None,
            Err(_) => return CommitOutcome::Unknown(ensure_commit_unknown(error)),
        };
        let create = expected_etag.is_none();
        let view_exists = || self.inner.view_exists(ident).ok();
        match current {
            Some((etag, CatalogTablePointer::Generic(pointer)))
                if unique
                    && pointer.table_uuid == intended.table_uuid
                    && pointer.format.eq_ignore_ascii_case(&intended.format)
                    && pointer.properties == intended.properties
                    && pointer.schema == intended.schema
                    && StorageLocation::parse(&intended.location)
                        .is_ok_and(|location| location.matches(&pointer.location)) =>
            {
                if create && conflict && view_exists() != Some(false) {
                    return CommitOutcome::Unknown(ensure_commit_unknown(error));
                }
                CommitOutcome::Committed(LoadedGenericTable {
                    ident: ident.clone(),
                    etag,
                    pointer,
                })
            }
            // This writer's unique location is already live under the same table UUID, but a
            // concurrent metadata update (such as ALTER TABLE) modified properties, schema, or
            // format before settlement read the pointer back. Never report NotCommitted and risk
            // deleting the live version directory.
            Some((_, CatalogTablePointer::Generic(pointer)))
                if unique
                    && pointer.table_uuid == intended.table_uuid
                    && StorageLocation::parse(&intended.location)
                        .is_ok_and(|location| location.matches(&pointer.location)) =>
            {
                CommitOutcome::Unknown(ensure_commit_unknown(error))
            }
            // Any non-conflict error raised after the pointer write was attempted (e.g. a lost
            // response or a failed post-write view check) leaves publication uncertain.
            _ if !conflict => CommitOutcome::Unknown(ensure_commit_unknown(error)),
            Some((_, CatalogTablePointer::Generic(pointer)))
                if create || (unique && pointer.table_uuid == intended.table_uuid) =>
            {
                CommitOutcome::NotCommitted(error)
            }
            Some(_) if create => CommitOutcome::NotCommitted(error),
            Some(_) if unique => CommitOutcome::Unknown(ensure_commit_unknown(error)),
            _ => CommitOutcome::Unknown(ensure_commit_unknown(error)),
        }
    }

    /// Points `current` at `location` and keeps everything else about the table.
    pub(crate) fn repoint_generic_table_outcome(
        &self,
        current: &LoadedGenericTable,
        location: &str,
        origin: &WriteOriginWire,
    ) -> CommitOutcome {
        let next = GenericTablePointer {
            location: location.to_owned(),
            ..current.pointer.clone()
        };
        self.replace_generic_table_outcome(
            current.ident.namespace.levels(),
            &current.ident.name,
            &current.etag,
            &next,
            true,
            origin,
        )
        .map(drop)
    }

    pub fn drop_generic_table_with_origin(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.drop_generic_table_with_outcome(namespace, name, purge, origin)
            .map(drop)
    }

    /// Drops a generic table. A purge first checks that the table owns everything in its
    /// location, so a refused purge leaves both the pointer and the files.
    pub fn drop_generic_table_with_outcome(
        &self,
        namespace: &[String],
        name: &str,
        purge: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<PurgeOutcome, IoError> {
        let ident = build_ident(namespace, name)?;
        let loaded = match self.load_table_pointer(namespace, name)? {
            Some((etag, CatalogTablePointer::Generic(pointer))) => LoadedGenericTable {
                ident,
                etag,
                pointer,
            },
            Some((_, CatalogTablePointer::Iceberg(_))) => {
                exn::bail!(IoError::invalid_sql(format!(
                    "Table '{ident}' is an Iceberg table, not a generic table"
                )));
            }
            None => {
                exn::bail!(IoError::table_not_found(format!(
                    "Table '{ident}' not found"
                )));
            }
        };
        self.drop_loaded_generic_table_with_outcome(loaded, purge, origin)
    }

    /// Drops an already-loaded generic table revision pinned by its ETag, avoiding a TOCTOU
    /// re-load between pointer inspection and conditional deletion.
    pub(crate) fn drop_loaded_generic_table_with_outcome(
        &self,
        loaded: LoadedGenericTable,
        purge: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<PurgeOutcome, IoError> {
        let ident = loaded.ident;
        let write_origin = crate::governance::write_origin(origin);
        crate::governance::check_managed_write(
            &ident.to_string(),
            &loaded.pointer.properties,
            origin,
        )?;
        if !purge {
            self.with_cas_err(|inner| {
                inner.drop_generic_table_if_match_with_origin(
                    &ident,
                    &loaded.etag,
                    false,
                    &write_origin,
                )
            })?;
            return Ok(PurgeOutcome::NotRequested);
        }
        let location = StorageLocation::parse(&loaded.pointer.location)?;
        if self.check_warehouse_child(&location).is_err() {
            exn::bail!(IoError::invalid_sql(format!(
                "DROP TABLE '{ident}' PURGE is not supported for external table locations outside the catalog warehouse"
            )));
        }
        if !self.is_location_exclusively_owned_by(ident.namespace.levels(), &ident.name, &location)
        {
            exn::bail!(IoError::invalid_sql(format!(
                "DROP TABLE '{ident}' PURGE refused because another catalog table shares or overlaps its location"
            )));
        }
        self.check_no_local_symlinks(&loaded.pointer.location)?;
        crate::validate_dataset_ancestors(location.as_str(), &self.credentials)?;
        let _lock = if location.is_remote() {
            None
        } else {
            Some(crate::sink::lock_sink_target(
                &crate::local_path_from_location(location.as_str())?,
            )?)
        };
        let inventory = DatasetInventory::validate(
            location.as_str(),
            &loaded.pointer.format,
            &self.credentials,
        )?;
        self.with_cas_err(|inner| {
            inner.drop_generic_table_if_match_with_origin(
                &ident,
                &loaded.etag,
                false,
                &write_origin,
            )
        })?;
        let files_deleted = inventory.delete(&self.credentials)?;
        self.cleanup_purged_entry(&ident);
        Ok(PurgeOutcome::Purged { files_deleted })
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer
    /// after dataset files have been committed.
    pub fn publish_generic_sink(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.publish_generic_sink_with_schema(
            bound,
            format,
            location,
            None,
            table_properties,
            origin,
        )
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer,
    /// persisting declared column types on non-self-describing text formats (`jsonl`, `csv`,
    /// `tsv`).
    pub fn publish_generic_sink_with_schema(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.publish_generic_sink_with_layout(
            bound,
            format,
            location,
            schema,
            &[],
            table_properties,
            origin,
        )
    }

    /// Publishes or CAS-replaces the `_catalog/tables/<ns>/<table>.json` generic table pointer,
    /// persisting declared column types on non-self-describing text formats (`jsonl`, `csv`,
    /// `tsv`) and declared partition column metadata for partitioned generic tables.
    #[expect(
        clippy::too_many_arguments,
        reason = "Generic CAS sink publication mirrors catalog target, format, location, schema, partition layout, properties, and write origin."
    )]
    pub fn publish_generic_sink_with_layout(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        partition_by: &[String],
        table_properties: &BTreeMap<String, Option<String>>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        self.publish_generic_sink_outcome(
            bound,
            format,
            location,
            schema,
            partition_by,
            table_properties,
            false,
            false,
            origin,
        )
        .into_result()
    }

    /// Like [`Self::publish_generic_sink_with_layout`], and on an error decides whether the
    /// pointer was published. See [`Self::replace_generic_table_outcome`] for `unique_location`.
    #[expect(
        clippy::too_many_arguments,
        reason = "Generic CAS sink publication mirrors catalog target, format, location, schema, partition layout, properties, ownership flags, and write origin."
    )]
    pub(crate) fn publish_generic_sink_outcome(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        partition_by: &[String],
        table_properties: &BTreeMap<String, Option<String>>,
        unique_location: bool,
        managed_location: bool,
        origin: &WriteOriginWire,
    ) -> CommitOutcome {
        if bound.is_dml_write {
            return match self.preflight_generic_sink(bound, table_properties, origin) {
                Ok(()) => CommitOutcome::Committed(()),
                Err(error) => CommitOutcome::NotCommitted(error),
            };
        }
        let pointer = match self.generic_sink_pointer(
            bound,
            format,
            location,
            schema,
            partition_by,
            table_properties,
            managed_location,
            origin,
        ) {
            Ok(pointer) => pointer,
            Err(error) => return CommitOutcome::NotCommitted(error),
        };
        match &bound.base {
            None => {
                self.create_generic_table_outcome(&bound.namespace, &bound.name, &pointer, origin)
            }
            Some(base) => self.replace_generic_table_outcome(
                &bound.namespace,
                &bound.name,
                &base.etag,
                &pointer,
                unique_location,
                origin,
            ),
        }
        .map(drop)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Generic CAS sink publication mirrors catalog target, format, location, schema, partition layout, properties, ownership flags, and write origin."
    )]
    fn generic_sink_pointer(
        &self,
        bound: &CasGenericCatalogWrite,
        format: &str,
        location: &str,
        schema: Option<&goose_ir::Schema>,
        partition_by: &[String],
        table_properties: &BTreeMap<String, Option<String>>,
        managed_location: bool,
        origin: &WriteOriginWire,
    ) -> exn::Result<GenericTablePointer, IoError> {
        let label = build_ident(&bound.namespace, &bound.name)?.to_string();
        if let Some(reserved) = table_properties
            .keys()
            .find(|key| crate::dataset_layout::is_reserved_generic_table_property(key))
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot modify reserved catalog property '{reserved}'"
            )));
        }
        let canonical = StorageLocation::parse(location)?;
        self.check_warehouse_child(&canonical)?;
        let declared_cols = schema.and_then(|s| schema_to_generic_column_specs(format, s));
        let mut properties = match &bound.base {
            None => {
                crate::governance::build_created_table_properties(&label, table_properties, origin)?
            }
            Some(base) => crate::governance::build_replaced_table_properties(
                &label,
                &base.properties,
                table_properties,
                origin,
            )?,
        };
        let key = crate::dataset_layout::CAS_PARTITION_COLUMNS_PROPERTY;
        match crate::dataset_layout::encode_cas_partition_columns(partition_by) {
            Some(encoded) => properties.insert(key.to_owned(), encoded),
            None => properties.remove(key),
        };
        if managed_location {
            properties.insert(CAS_MANAGED_LOCATION_PROPERTY.to_owned(), "true".to_owned());
        } else {
            properties.remove(CAS_MANAGED_LOCATION_PROPERTY);
        }
        let pointer = match &bound.base {
            None => {
                self.ensure_namespace_path(&bound.namespace)?;
                GenericTablePointer::with_generated_uuid(format, canonical, properties)
            }
            Some(base) => GenericTablePointer::new(format, &base.table_uuid, canonical, properties),
        }
        .map_err(map_cas_error)?;
        Ok(match declared_cols {
            Some(columns) => pointer.with_schema(columns),
            None => pointer,
        })
    }
}
