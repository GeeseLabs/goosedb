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

//! The `goose.managed_by` ownership fence on Iceberg table mutations.
//!
//! A table whose `goose.managed_by` property names an owner accepts commits, maintenance,
//! and managed creation only from that owner or from an explicit override. Writers check the
//! metadata they are about to create or replace before staging new metadata, so a rejected
//! write leaves the table unchanged and prevents ad-hoc writers from squatting `goose.managed_by`.

use std::collections::BTreeMap;
use std::collections::HashMap;

use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_iceberg_catalog::WriteOrigin;
use goose_ir::SinkOptions;
use goose_ir::WriteOriginWire;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;

/// Converts the writer identity carried by a plan into the catalog's.
pub fn write_origin(origin: &WriteOriginWire) -> WriteOrigin {
    match origin {
        WriteOriginWire::Adhoc => WriteOrigin::Adhoc,
        WriteOriginWire::Managed(owner) => WriteOrigin::Managed(owner.clone()),
        WriteOriginWire::Override => WriteOrigin::Override,
    }
}

/// Rejects a mutation of `table` by `origin` when its `properties` record another owner.
///
/// The error is an access error that names the table, the recorded owner and the writer.
pub fn check_table_write(
    table: &str,
    properties: &HashMap<String, String>,
    origin: &WriteOriginWire,
) -> exn::Result<(), IoError> {
    let owner: BTreeMap<String, String> = properties
        .get_key_value(MANAGED_BY_PROPERTY)
        .map(|(key, value)| (key.clone(), value.clone()))
        .into_iter()
        .collect();
    goose_iceberg_catalog::check_managed_write(table, &owner, &write_origin(origin))
        .map_err(|err| catalog_error(&err).into())
}

/// Names the table a write targets in ownership errors: the catalog identifier when the
/// write publishes through a catalog, otherwise the redacted location.
pub(crate) fn table_label(location: &str, options: &SinkOptions) -> String {
    match options.iceberg_catalog.as_deref() {
        Some(target) => target
            .namespace
            .iter()
            .chain([&target.name])
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("."),
        None => crate::redact_uri(location),
    }
}

/// Maps a typed catalog error to the storage error with the same meaning.
pub(crate) fn catalog_error(err: &CatalogError) -> IoError {
    let message = err.to_string();
    match err {
        CatalogError::AlreadyExists(_) | CatalogError::CommitConflict { .. } => {
            IoError::cas_conflict(message)
        }
        CatalogError::AmbiguousIdentifier(_) => IoError::invalid_sql(message),
        CatalogError::NotFound(_) => IoError::table_not_found(message),
        CatalogError::OwnershipConflict { .. } => IoError::access_denied(message),
    }
}

/// JSON form of [`WriteOriginWire`]: `"adhoc"`, `{"managed": "<owner>"}` or `"override"`.
#[derive(Serialize, Deserialize)]
#[serde(remote = "WriteOriginWire", rename_all = "snake_case")]
pub enum WriteOriginDef {
    Adhoc,
    Managed(String),
    Override,
}
