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

//! Format-neutral table ownership fencing (`goose.managed_by`) and commit governance
//! (`CommitGovernance`, `CommitPrecondition`, `goose.idempotency_key`, and `WriteOrigin`).

use std::collections::BTreeMap;
use std::collections::HashMap;

use goose_iceberg_catalog::CatalogError;
pub use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
pub use goose_iceberg_catalog::WriteOrigin;
pub use goose_ir::CommitGovernance;
pub use goose_ir::CommitPrecondition;
use goose_ir::SinkOptions;
pub use goose_ir::WriteOriginWire;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;

/// Commit metadata key recording a caller-supplied commit idempotency token
/// (`goose.idempotency_key`).
pub const IDEMPOTENCY_KEY: &str = SinkOptions::IDEMPOTENCY_KEY;

const fn const_str_eq(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    true
}

const _: () = assert!(const_str_eq(
    SinkOptions::MANAGED_BY_PROPERTY,
    MANAGED_BY_PROPERTY,
));
const _: () = assert!(const_str_eq(
    IDEMPOTENCY_KEY,
    goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY,
));

/// Converts the writer identity carried by a plan into the catalog's [`WriteOrigin`].
pub fn write_origin(origin: &WriteOriginWire) -> WriteOrigin {
    match origin {
        WriteOriginWire::Adhoc => WriteOrigin::Adhoc,
        WriteOriginWire::Managed(owner) => WriteOrigin::Managed(owner.clone()),
        WriteOriginWire::Override => WriteOrigin::Override,
    }
}

/// Rejects a mutation of `table` by `origin` when its `properties` record another owner.
///
/// Returns an `AccessDenied` error naming the table, recorded owner, and writer on conflict.
pub fn check_managed_write(
    table: &str,
    properties: &BTreeMap<String, String>,
    origin: &WriteOriginWire,
) -> exn::Result<(), IoError> {
    goose_iceberg_catalog::check_managed_write(table, properties, &write_origin(origin))
        .map_err(|err| catalog_error(&err).into())
}

/// Rejects a mutation of `table` by `origin` against a `HashMap` property map.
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
    check_managed_write(table, &owner, origin)
}

/// Builds and validates initial table properties for a newly created catalog table, stamping
/// `goose.managed_by` automatically for `WriteOriginWire::Managed` and preventing squatting by
/// unauthorized writers.
pub fn build_created_table_properties(
    table: &str,
    updates: &BTreeMap<String, Option<String>>,
    origin: &WriteOriginWire,
) -> exn::Result<BTreeMap<String, String>, IoError> {
    let mut properties = BTreeMap::new();
    for (key, value) in updates {
        let value = value
            .as_ref()
            .ok_or_else(|| IoError::invalid_sql("Cannot remove properties from a new table"))?;
        properties.insert(key.clone(), value.clone());
    }
    if let WriteOriginWire::Managed(owner) = origin {
        let stored = properties
            .entry(MANAGED_BY_PROPERTY.to_owned())
            .or_insert_with(|| owner.clone());
        if stored != owner {
            exn::bail!(IoError::access_denied(format!(
                "Table owner '{stored}' does not match write origin '{owner}'"
            )));
        }
    }
    check_managed_write(table, &properties, origin)?;
    Ok(properties)
}

/// Builds and validates table properties for a `CREATE OR REPLACE TABLE` mutation against
/// `prior_properties`, enforcing `goose.managed_by` on both the prior and replacement states.
pub fn build_replaced_table_properties(
    table: &str,
    prior_properties: &BTreeMap<String, String>,
    updates: &BTreeMap<String, Option<String>>,
    origin: &WriteOriginWire,
) -> exn::Result<BTreeMap<String, String>, IoError> {
    check_managed_write(table, prior_properties, origin)?;
    let mut next = prior_properties.clone();
    for (key, value) in updates {
        if let Some(value) = value {
            next.insert(key.clone(), value.clone());
        } else {
            next.remove(key);
        }
    }
    if let WriteOriginWire::Managed(owner) = origin {
        let stored = next
            .entry(MANAGED_BY_PROPERTY.to_owned())
            .or_insert_with(|| owner.clone());
        if stored != owner {
            exn::bail!(IoError::access_denied(format!(
                "Table owner '{stored}' does not match write origin '{owner}'"
            )));
        }
    }
    check_managed_write(table, &next, origin)?;
    Ok(next)
}

/// Names the table a write targets in ownership errors: the catalog identifier when the
/// write publishes through a catalog, otherwise the redacted location.
pub(crate) fn table_label(location: &str, options: &SinkOptions) -> String {
    if let Some(target) = options.iceberg_catalog.as_deref() {
        return target
            .namespace
            .iter()
            .chain([&target.name])
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(".");
    }
    if let Some(target) = options.cas_generic_catalog.as_deref() {
        return target
            .namespace
            .iter()
            .chain([&target.name])
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(".");
    }
    crate::redact_uri(location)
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
