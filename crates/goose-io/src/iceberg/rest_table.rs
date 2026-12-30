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

//! Tables of an Iceberg REST catalog as write targets.
//!
//! A writer stores data files and manifests under the table location with the credentials the
//! catalog vended, then publishes them with one table commit. `RestCommit` derives the
//! commit from the difference between the metadata it loaded and the metadata it publishes,
//! guarded by requirements on every identifier and snapshot reference it built on. A writer
//! whose requirements fail reloads the table and rebuilds its snapshot on the current state.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;

use goose_ir::CommitPrecondition;
use goose_ir::ErrorCode;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;
use goose_vector::QueryDeadline;
use serde_json::Map;
use serde_json::Value;
use serde_json::json;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::error_detail::is_rest_stage_create_unsupported;
use crate::iceberg::catalog::CatalogRebasePolicy;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::parse_metadata_filename_version;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::rest_client::CommitTableRequest;
use crate::iceberg::rest_client::CreateTableRequest;
use crate::iceberg::rest_client::IcebergRestClient;
use crate::iceberg::rest_client::LoadTableResponse;
use crate::iceberg::rest_client::TableIdentifier;
use crate::iceberg::writer::prepare::advanced_by_pure_replace;
use crate::iceberg::writer::prepare::find_idempotent_snapshot;
use crate::iceberg::writer::prepare::is_pure_replace_chain;
use crate::iceberg::writer::publish::RemoteMetadataPublish;
use crate::iceberg::writer::serialize_iceberg_metadata_json;
use crate::object_store::before_deadline;
use crate::opendal_store::retry_backoff;
use crate::run_io;

/// Location in the metadata of a new table until its catalog assigns one. It is never sent.
pub(crate) const UNASSIGNED_LOCATION: &str = "unassigned";

/// Time allowed for checking the outcome of a failed creation.
const CLEANUP_TIMEOUT_MS: u64 = 15_000;

/// Commits one write sends before it reports a persistent conflict.
pub const MAX_COMMIT_ATTEMPTS: usize = 5;

/// One table of a REST catalog and the client session that may change it.
#[derive(Clone, Debug)]
pub struct RestTable {
    client: IcebergRestClient,
    namespace: Vec<String>,
    name: String,
    /// Identity the catalog assigned when it staged this table for creation.
    staged_uuid: Option<String>,
}

/// A table revision, with the grants the catalog vended for it.
pub struct LoadedRestTable {
    pub metadata_location: String,
    pub metadata: IcebergTableMetadata,
    pub credentials: StorageCredentials,
    /// The response verbatim. Requirements quote the identifiers the catalog reported.
    json: Value,
}

impl LoadedRestTable {
    /// Open the exact revision returned by the catalog, using the session's scoped grants.
    pub fn into_source(
        self,
        name: &str,
        resolve: impl FnOnce(&str, StorageCredentials) -> exn::Result<StorageCredentials, IoError>,
    ) -> exn::Result<IcebergTableSource, IoError> {
        let credentials = resolve(&self.metadata_location, self.credentials)?;
        let store = crate::open_store_for_location(&self.metadata_location, credentials.clone())?;
        IcebergTableSource::open_loaded_metadata_at(
            name,
            &self.metadata_location,
            IcebergSnapshotSelector::Current,
            store,
            credentials,
            self.metadata,
        )
    }
}

/// Location and grants the catalog assigned to a table that does not exist yet.
struct StagedRestTable {
    location: String,
    credentials: StorageCredentials,
    uuid: Option<String>,
}

impl RestTable {
    pub fn new(client: IcebergRestClient, namespace: Vec<String>, name: impl Into<String>) -> Self {
        Self {
            client,
            namespace,
            name: name.into(),
            staged_uuid: None,
        }
    }

    pub(crate) fn same_table(&self, other: &Self) -> bool {
        self.client.base_url() == other.client.base_url()
            && self.namespace == other.namespace
            && self.name == other.name
    }

    /// Dotted identifier for messages.
    pub(crate) fn label(&self) -> String {
        format!("{}.{}", self.namespace.join("."), self.name)
    }

    fn namespace_key(&self) -> String {
        self.namespace.join("\u{1f}")
    }

    /// Loads the current revision, or `None` when the catalog has no such table.
    pub fn load(&self) -> exn::Result<Option<LoadedRestTable>, IoError> {
        let client = self.client.clone();
        let (namespace, name) = (self.namespace_key(), self.name.clone());
        let response = match run_io(async move { client.load_table(&namespace, &name).await }) {
            Ok(response) => response,
            Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        self.parse_loaded(response).map(Some)
    }

    fn parse_loaded(&self, response: LoadTableResponse) -> exn::Result<LoadedRestTable, IoError> {
        let json = response.metadata.clone().ok_or_else(|| {
            IoError::data_corruption(format!(
                "Iceberg REST table '{}' response is missing its metadata",
                self.label()
            ))
        })?;
        let metadata = IcebergTableMetadata::parse_and_validate(&json.to_string(), &self.label())?;
        let (metadata_location, credentials) = self.registration(response)?;
        Ok(LoadedRestTable {
            metadata_location,
            metadata,
            credentials,
            json,
        })
    }

    fn registration(
        &self,
        response: LoadTableResponse,
    ) -> exn::Result<(String, StorageCredentials), IoError> {
        self.client
            .registration(response, &self.namespace_key(), &self.name)
    }

    /// Asks the catalog where it would place this table, without creating it.
    fn stage(&self, location: Option<&str>) -> exn::Result<StagedRestTable, IoError> {
        let request = CreateTableRequest {
            name: self.name.clone(),
            location: location.map(table_uri).transpose()?,
            // The commit supplies the schema. Staging only assigns an identity, a location
            // and grants, so any valid schema serves.
            schema: json!({
                "type": "struct",
                "schema-id": 0,
                "fields": [{"id": 1, "name": "staged", "type": "long", "required": false}],
            }),
            partition_spec: None,
            write_order: None,
            stage_create: true,
            properties: BTreeMap::new(),
        };
        let client = self.client.clone();
        let namespace = self.namespace_key();
        let response = run_io(async move { client.create_table(&namespace, &request).await })?;
        let field = |key: &str| {
            let value = response.metadata.as_ref()?.get(key)?.as_str()?;
            Some(value.trim_end_matches('/').to_owned())
        };
        let uuid = field("table-uuid");
        let location = field("location").ok_or_else(|| {
            IoError::data_corruption(format!(
                "Iceberg REST catalog assigned no location to table '{}'",
                self.label()
            ))
        })?;
        let (_, credentials) = self.registration(response)?;
        let location = if crate::is_remote_uri(&location) {
            location
        } else {
            crate::local_path_from_location(&location)?
                .to_string_lossy()
                .into_owned()
        };
        Ok(StagedRestTable {
            location,
            credentials,
            uuid,
        })
    }

    /// Stages this table, creating missing namespaces first if `create_namespace` is set, as in
    /// the other Iceberg catalogs.
    fn stage_in_namespace(
        &self,
        location: Option<&str>,
        create_namespace: bool,
    ) -> exn::Result<StagedRestTable, IoError> {
        match self.stage(location) {
            Err(error) if error.code == ErrorCode::TableNotFound => {
                if !create_namespace {
                    return Err(error.raise(IoError::table_not_found(format!(
                        "Iceberg REST namespace '{}' does not exist",
                        self.namespace.join(".")
                    ))));
                }
                self.ensure_namespace()?;
                self.stage(location)
            }
            staged => staged,
        }
    }

    /// The location the catalog assigns to this new table, or an empty string when it assigns
    /// one only while it creates the table.
    pub fn assigned_location(&self, create_namespace: bool) -> exn::Result<String, IoError> {
        if self.client.is_s3_tables() {
            if !create_namespace {
                let (client, namespace) = (self.client.clone(), self.namespace_key());
                run_io(async move { client.list_tables(&namespace).await })?;
            }
            return Ok(String::new());
        }
        let staged = match self.stage(None) {
            Err(error) if error.code == ErrorCode::TableNotFound => {
                if !create_namespace {
                    return Err(error.raise(IoError::table_not_found(format!(
                        "Iceberg REST namespace '{}' does not exist",
                        self.namespace.join(".")
                    ))));
                }
                self.ensure_namespace()?;
                self.stage(None)
            }
            staged => staged,
        };
        match staged {
            Ok(staged) => Ok(staged.location),
            // Catalogs without staged creation reject the request itself.
            Err(error) if is_rest_stage_create_unsupported(&error) => Ok(String::new()),
            Err(error) => Err(error),
        }
    }

    fn ensure_namespace(&self) -> exn::Result<(), IoError> {
        for depth in 1..=self.namespace.len() {
            let client = self.client.clone();
            let levels = self.namespace[..depth].to_vec();
            match run_io(async move { client.create_namespace(&levels, &BTreeMap::new()).await }) {
                Err(error) if error.code != ErrorCode::CasConflict => return Err(error),
                _ => {}
            }
        }
        Ok(())
    }

    /// Credentials for writing this table at `location`, with the authority to publish its
    /// commits. `resolve` turns the grants the catalog vended, possibly none, into the storage
    /// credentials of the session. Without a location the credentials only create the table.
    pub fn write_credentials(
        mut self,
        location: &str,
        resolve: impl FnOnce(StorageCredentials) -> exn::Result<StorageCredentials, IoError>,
    ) -> exn::Result<StorageCredentials, IoError> {
        if location.is_empty() {
            return Ok(StorageCredentials::default().with_table_publisher(self));
        }
        let credentials = match self.load()? {
            Some(loaded) => {
                if !crate::same_storage_location(location, &loaded.metadata.location) {
                    exn::bail!(IoError::access_denied(format!(
                        "Write location does not match the location of Iceberg REST table '{}'",
                        self.label()
                    )));
                }
                loaded.credentials
            }
            None => match self.stage_in_namespace(Some(location), true) {
                Ok(staged) => {
                    if !crate::same_storage_location(location, &staged.location) {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Iceberg REST catalog does not accept the requested location for table '{}'",
                            self.label()
                        )));
                    }
                    self.staged_uuid = staged.uuid;
                    staged.credentials
                }
                // A catalog without staged creation can still create the table at commit.
                Err(error) if is_rest_stage_create_unsupported(&error) => {
                    StorageCredentials::default()
                }
                Err(error) => return Err(error),
            },
        };
        Ok(resolve(credentials)?.with_table_publisher(self))
    }

    /// Binds a write to the loaded revision, or to the absence of the table.
    pub fn bind(&self, loaded: Option<&LoadedRestTable>) -> IcebergCatalogWrite {
        IcebergCatalogWrite {
            kind: IcebergCatalogKind::Rest,
            warehouse: self.client.base_url().to_owned(),
            namespace: self.namespace.clone(),
            name: self.name.clone(),
            base: loaded.map(|loaded| {
                (
                    loaded.metadata.table_uuid.clone(),
                    loaded.metadata_location.clone(),
                )
            }),
        }
    }

    /// Binds `CREATE [OR REPLACE] TABLE` against the current table.
    pub fn bind_create(
        &self,
        location: &str,
        replace: bool,
    ) -> exn::Result<IcebergCatalogWrite, IoError> {
        let loaded = self.load()?;
        if loaded.is_none() && !location.is_empty() && self.client.is_s3_tables() {
            exn::bail!(IoError::invalid_sql(
                "Amazon S3 Tables assigns table locations; remove LOCATION"
            ));
        }
        if let Some(loaded) = &loaded {
            // A location is missing only because the table did not exist when it was resolved.
            if !replace || location.is_empty() {
                exn::bail!(IoError::cas_conflict(format!(
                    "Table '{}' already exists in Iceberg catalog",
                    self.label()
                )));
            }
            if !crate::same_storage_location(location, &loaded.metadata.location) {
                exn::bail!(IoError::invalid_sql(
                    "CREATE OR REPLACE TABLE cannot change the location of a catalog table"
                ));
            }
        }
        Ok(self.bind(loaded.as_ref()))
    }

    /// Renames the table within its catalog. Its storage location does not change.
    pub fn rename(&self, namespace: Vec<String>, name: String) -> exn::Result<(), IoError> {
        let client = self.client.clone();
        let source = TableIdentifier {
            namespace: self.namespace.clone(),
            name: self.name.clone(),
        };
        let destination = TableIdentifier { namespace, name };
        run_io(async move { client.rename_table(&source, &destination).await })
    }

    fn create_empty(&self, next: &Value, located: bool) -> exn::Result<LoadTableResponse, IoError> {
        let mut request = create_request(&self.name, next);
        if !located {
            request.location = None;
        }
        let create = || {
            let (client, namespace) = (self.client.clone(), self.namespace_key());
            let request = request.clone();
            run_io(async move { client.create_table(&namespace, &request).await })
        };
        match create() {
            Err(error) if error.code == ErrorCode::TableNotFound => {
                self.ensure_namespace()?;
                create()
            }
            created => created,
        }
    }

    pub(crate) fn create_unlocated(&self, bytes: &[u8]) -> exn::Result<LoadedRestTable, IoError> {
        let response = self.create_empty(&parse_next(bytes)?, false)?;
        self.parse_loaded(response)
    }

    /// Takes responsibility for a table this session just created empty, until a write to it
    /// commits.
    pub fn created(&self, uuid: String) -> CreatedRestTable {
        CreatedRestTable {
            table: self.clone(),
            uuid: Some(uuid),
        }
    }

    /// Report an empty table left behind after a failed write.
    fn discard_empty(&self, uuid: &str) -> exn::Result<(), IoError> {
        // The deadline of a failed query has often passed already.
        let _deadline = QueryDeadline::after_ms(Some(CLEANUP_TIMEOUT_MS)).replace();
        let Some(loaded) = self.load()? else {
            return Ok(());
        };
        if loaded.metadata.table_uuid != uuid || !loaded.metadata.snapshots.is_empty() {
            return Ok(());
        }
        // REST DELETE cannot assert a UUID or snapshot. Even a non-purging drop
        // could unregister a replacement or a concurrent writer's committed table.
        Err(IoError::cas_conflict("Cannot conditionally drop an Iceberg REST table").into())
    }

    /// Drops the table. Returns false when the catalog has no such table.
    pub fn drop_table(&self, purge: bool) -> exn::Result<bool, IoError> {
        let client = self.client.clone();
        let (namespace, name) = (self.namespace_key(), self.name.clone());
        match run_io(async move { client.drop_table(&namespace, &name, purge).await }) {
            Ok(()) => Ok(true),
            Err(error) if error.code == ErrorCode::TableNotFound => Ok(false),
            Err(error)
                if error.code == ErrorCode::InvalidSql && !purge && self.client.is_s3_tables() =>
            {
                Err(error.raise(IoError::invalid_sql(
                    "Amazon S3 Tables cannot keep the data of a dropped table; use DROP TABLE ... PURGE",
                )))
            }
            Err(error) => Err(error),
        }
    }
}

/// An empty table created ahead of the query that fills it, for a catalog that does not stage
/// creations. Check for a leftover table unless the write commits and calls [`Self::keep`].
#[derive(Debug)]
pub struct CreatedRestTable {
    table: RestTable,
    uuid: Option<String>,
}

impl CreatedRestTable {
    /// Dotted identifier for messages.
    pub fn label(&self) -> String {
        self.table.label()
    }

    /// Leaves the table in the catalog after its first write committed.
    pub fn keep(mut self) {
        self.uuid = None;
    }

    /// Reports a leftover empty table without risking a name-based drop.
    pub fn discard(mut self) -> exn::Result<(), IoError> {
        match self.uuid.take() {
            Some(uuid) => self.table.discard_empty(&uuid),
            None => Ok(()),
        }
    }
}

impl Drop for CreatedRestTable {
    fn drop(&mut self) {
        let Some(uuid) = self.uuid.take() else {
            return;
        };
        if let Err(error) = self.table.discard_empty(&uuid) {
            log::warn!(
                "The empty table '{}' of a failed CREATE TABLE AS could not be removed ({})",
                self.table.label(),
                error.code,
            );
        }
    }
}

/// Table location in the form metadata records: a URI for local paths.
fn table_uri(location: &str) -> exn::Result<String, IoError> {
    if crate::is_remote_uri(location) {
        return Ok(location.trim_end_matches('/').to_owned());
    }
    crate::iceberg::metadata::path_to_file_uri(&crate::local_path_from_location(location)?)
}

/// Waits before a write that lost commit attempt `attempt` builds on the newer revision. The
/// query deadline still applies.
pub(crate) fn commit_backoff(attempt: usize) -> exn::Result<(), IoError> {
    run_io(before_deadline(QueryDeadline::current(), async move {
        retry_backoff(Duration::ZERO, attempt).await;
        Ok(())
    }))
}

/// A commit to a REST table, built on the revision it loaded.
pub(crate) struct RestCommit {
    table: RestTable,
    previous: Option<LoadedRestTable>,
    /// The caller chose the location of a new table instead of leaving it to the catalog.
    located: bool,
}

impl RestCommit {
    /// Loads the table a write is bound to. A table that changed since binding conflicts
    /// unless `policy` allows rebasing or idempotent replay on the newer revision.
    pub(crate) fn open(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        policy: CatalogRebasePolicy<'_>,
    ) -> exn::Result<Self, IoError> {
        let table = credentials
            .table_publisher()
            .filter(|table| {
                table.client.base_url() == target.warehouse
                    && table.namespace == target.namespace
                    && table.name == target.name
            })
            .ok_or_else(|| {
                IoError::internal("Iceberg REST commit requires the catalog session of its table")
            })?
            .clone();
        let previous = table.load()?;
        let bound = match (&previous, &target.base) {
            (None, None) => true,
            (Some(loaded), None) => policy
                .idempotency_key
                .is_some_and(|key| find_idempotent_snapshot(&loaded.metadata, key).is_some()),
            (Some(loaded), Some((uuid, metadata_location))) => {
                loaded.metadata.table_uuid == *uuid
                    && (policy.same_layout
                        || loaded.metadata_location == *metadata_location
                        || policy.idempotency_key.is_some_and(|key| {
                            find_idempotent_snapshot(&loaded.metadata, key).is_some()
                        })
                        || matches!(
                            policy.expected_snapshot,
                            CommitPrecondition::RequireVersion(expected_id)
                                if is_pure_replace_chain(&loaded.metadata, expected_id)
                        ))
            }
            _ => false,
        };
        if !bound {
            if policy.expected_snapshot.is_checked()
                && match (&previous, &target.base) {
                    (_, None) => true,
                    (Some(loaded), Some((uuid, _))) => loaded.metadata.table_uuid == *uuid,
                    (None, Some(_)) => true,
                }
            {
                crate::iceberg::writer::prepare::validate_expected_snapshot_id(
                    previous.as_ref().map(|loaded| &loaded.metadata),
                    policy.expected_snapshot,
                )?;
            }
            exn::bail!(IoError::cas_conflict(
                "Iceberg catalog table changed since binding"
            ));
        }
        Ok(Self {
            table,
            previous,
            located: !location.is_empty(),
        })
    }

    /// Loads an existing table for maintenance.
    pub(crate) fn for_maintenance(table: &RestTable) -> exn::Result<Option<Self>, IoError> {
        Ok(table.load()?.map(|loaded| Self {
            table: table.clone(),
            previous: Some(loaded),
            located: true,
        }))
    }

    /// Replaces the base revision after a conflict. A dropped or recreated table is final.
    pub(crate) fn reload(&mut self) -> exn::Result<(), IoError> {
        let latest = self.table.load()?;
        match (&self.previous, &latest) {
            (Some(previous), Some(latest))
                if previous.metadata.table_uuid == latest.metadata.table_uuid => {}
            _ => exn::bail!(IoError::cas_conflict(format!(
                "Iceberg REST table '{}' was dropped or replaced during the write",
                self.table.label()
            ))),
        }
        self.previous = latest;
        Ok(())
    }

    /// Replaces the base revision after a conflict iff the REST table head strictly advanced past
    /// `prev_head` exclusively via pure physical `replace` compaction on the same table UUID.
    pub(crate) fn reload_if_pure_replace(
        &mut self,
        expected_id: i64,
        prev_head: Option<i64>,
    ) -> exn::Result<bool, IoError> {
        let latest = self.table.load()?;
        let (Some(previous), Some(current)) = (&self.previous, &latest) else {
            return Ok(false);
        };
        if previous.metadata.table_uuid != current.metadata.table_uuid
            || !advanced_by_pure_replace(&current.metadata, expected_id, prev_head)
        {
            return Ok(false);
        }
        self.previous = latest;
        Ok(true)
    }

    /// Version, metadata file and contents of the base revision.
    pub(crate) fn existing(&self) -> Option<(u64, String, IcebergTableMetadata)> {
        self.previous.as_ref().map(|loaded| {
            let file = loaded.metadata_location.rsplit('/').next();
            let version = file.and_then(parse_metadata_filename_version);
            (
                version.unwrap_or(0),
                loaded.metadata_location.clone(),
                loaded.metadata.clone(),
            )
        })
    }

    /// Loads the latest REST catalog revision of this table (verifying table UUID if a prior
    /// revision was loaded) without mutating `self.previous`.
    pub(crate) fn load_latest_existing(
        &self,
    ) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
        let Some(latest) = self.table.load()? else {
            return Ok(None);
        };
        if let Some(previous) = &self.previous
            && previous.metadata.table_uuid != latest.metadata.table_uuid
        {
            return Ok(None);
        }
        let file = latest.metadata_location.rsplit('/').next();
        let version = file.and_then(parse_metadata_filename_version).unwrap_or(0);
        Ok(Some((version, latest.metadata_location, latest.metadata)))
    }

    pub(crate) fn staged_uuid(&self) -> Option<&str> {
        self.table
            .staged_uuid
            .as_deref()
            .filter(|_| self.previous.is_none())
    }

    /// Publishes serialized table metadata as one creation or commit and returns the location
    /// of its metadata file.
    pub(crate) fn publish(&self, bytes: &[u8]) -> exn::Result<String, IoError> {
        let mut next = parse_next(bytes)?;
        if let Some(uuid) = self.staged_uuid() {
            next["table-uuid"] = json!(uuid);
        }
        self.send(&next).or_else(|error| {
            // A conflict does not prove that nothing was applied. When a proxy repeats a request
            // whose response it lost, the repetition conflicts with its own first copy.
            let conflict = error.code == ErrorCode::CasConflict;
            if !conflict && error.code != ErrorCode::CommitUnknown {
                return Err(error);
            }
            match self.landed(&next) {
                Ok(Some(landed)) => Ok(landed),
                Err(unverified) if conflict => {
                    Err(unverified.raise(IoError::commit_unknown(format!(
                        "Iceberg REST commit outcome unknown after a conflict: {}",
                        error.message
                    ))))
                }
                _ => Err(error),
            }
        })
    }

    /// Publishes and tells a conflict, which may be rebased, from a rejection and from an
    /// unknown outcome.
    pub(crate) fn publish_attempt(&self, bytes: &[u8]) -> RemoteMetadataPublish {
        match self.publish(bytes) {
            Ok(_) => RemoteMetadataPublish::Committed,
            Err(error) => match error.code {
                ErrorCode::CommitUnknown => RemoteMetadataPublish::Ambiguous(error),
                ErrorCode::CasConflict => RemoteMetadataPublish::DefiniteConflict(error),
                _ => RemoteMetadataPublish::DefiniteNotCommitted(error),
            },
        }
    }

    fn send(&self, next: &Value) -> exn::Result<String, IoError> {
        let client = self.table.client.clone();
        let (namespace, name) = (self.table.namespace_key(), self.table.name.clone());
        let base = match &self.previous {
            // An empty table needs no data files, so the catalog can create it directly.
            None if items(next, "snapshots").next().is_none() => {
                let created = self.table.create_empty(next, self.located)?;
                return self
                    .table
                    .registration(created)
                    .map(|(location, _)| location);
            }
            None => None,
            // Compare revisions in the same serialized form, whatever the catalog omitted.
            Some(loaded) => Some((
                parse_next(&serialize_iceberg_metadata_json(&loaded.metadata, None)?)?,
                &loaded.json,
            )),
        };
        let request = CommitTableRequest {
            requirements: requirements(base.as_ref().map(|(_, raw)| *raw)),
            updates: updates(base.as_ref().map_or(&Value::Null, |(base, _)| base), next)?,
        };
        run_io(async move { client.commit_table(&namespace, &name, &request).await })
            .map(|committed| committed.metadata_location)
    }

    /// The current metadata file, if the catalog holds the snapshot of a commit that did not
    /// report success.
    fn landed(&self, next: &Value) -> exn::Result<Option<String>, IoError> {
        let Some(id) = next["current-snapshot-id"].as_i64() else {
            return Ok(None);
        };
        let holds = |loaded: &LoadedRestTable| {
            let snapshots = &loaded.metadata.snapshots;
            snapshots.iter().any(|snapshot| snapshot.snapshot_id == id)
        };
        if self.previous.as_ref().is_some_and(holds) {
            return Ok(None);
        }
        let latest = self.table.load()?.filter(holds);
        Ok(latest.map(|latest| latest.metadata_location))
    }
}

fn parse_next(bytes: &[u8]) -> exn::Result<Value, IoError> {
    let parsed = goose_iceberg_spec::TableMetadata::parse(bytes).map_err(|e| {
        IoError::data_corruption(format!(
            "Invalid Iceberg metadata for a catalog commit: {e:#}"
        ))
    })?;
    Ok(parsed.json().clone())
}

fn items<'a>(metadata: &'a Value, collection: &str) -> impl Iterator<Item = &'a Value> {
    metadata[collection].as_array().into_iter().flatten()
}

fn refs(metadata: &Value) -> Map<String, Value> {
    let mut refs = metadata["refs"].as_object().cloned().unwrap_or_default();
    if let Some(id) = metadata["current-snapshot-id"]
        .as_i64()
        .filter(|id| *id >= 0)
    {
        refs.entry("main")
            .or_insert_with(|| json!({"type": "branch", "snapshot-id": id}));
    }
    refs
}

fn create_request(name: &str, next: &Value) -> CreateTableRequest {
    let active = |collection: &str, id: &str, current: &str| {
        items(next, collection)
            .find(|item| item[id] == next[current])
            .cloned()
    };
    let mut properties: BTreeMap<String, String> = next["properties"]
        .as_object()
        .into_iter()
        .flatten()
        .filter_map(|(key, value)| Some((key.clone(), value.as_str()?.to_owned())))
        .collect();
    // The catalog reads the format version of a new table from this reserved property.
    properties.insert("format-version".into(), next["format-version"].to_string());
    CreateTableRequest {
        name: name.to_owned(),
        location: next["location"].as_str().map(str::to_owned),
        schema: active("schemas", "schema-id", "current-schema-id").unwrap_or_default(),
        partition_spec: active("partition-specs", "spec-id", "default-spec-id"),
        write_order: active("sort-orders", "order-id", "default-sort-order-id"),
        stage_create: false,
        properties,
    }
}

/// Pins every identifier and reference of the base revision, so a commit never applies to a
/// table state the writer has not seen.
fn requirements(base: Option<&Value>) -> Vec<Value> {
    let Some(base) = base else {
        return vec![json!({"type": "assert-create"})];
    };
    let mut requirements = vec![json!({"type": "assert-table-uuid", "uuid": base["table-uuid"]})];
    for (kind, field, key) in [
        (
            "assert-current-schema-id",
            "current-schema-id",
            "current-schema-id",
        ),
        (
            "assert-last-assigned-field-id",
            "last-assigned-field-id",
            "last-column-id",
        ),
        (
            "assert-default-spec-id",
            "default-spec-id",
            "default-spec-id",
        ),
        (
            "assert-last-assigned-partition-id",
            "last-assigned-partition-id",
            "last-partition-id",
        ),
        (
            "assert-default-sort-order-id",
            "default-sort-order-id",
            "default-sort-order-id",
        ),
    ] {
        if let Some(value) = base.get(key).filter(|value| !value.is_null()) {
            requirements.push(json!({"type": kind, (field): value}));
        }
    }
    let refs = refs(base);
    let names: BTreeSet<&str> = refs.keys().map(String::as_str).chain(["main"]).collect();
    for name in names {
        let snapshot = refs.get(name).map(|reference| &reference["snapshot-id"]);
        requirements.push(json!({
            "type": "assert-ref-snapshot-id",
            "ref": name,
            "snapshot-id": snapshot,
        }));
    }
    requirements
}

/// The metadata updates that turn `base` into `next`. A null `base` describes a new table.
fn updates(base: &Value, next: &Value) -> exn::Result<Vec<Value>, IoError> {
    let mut updates = Vec::new();
    if base.is_null() {
        updates.push(json!({"action": "assign-uuid", "uuid": next["table-uuid"]}));
    }
    if base["format-version"] != next["format-version"] {
        updates.push(json!({
            "action": "upgrade-format-version",
            "format-version": next["format-version"],
        }));
    }
    if base["location"] != next["location"] {
        updates.push(json!({"action": "set-location", "location": next["location"]}));
    }
    // The ID of the last definition added of each kind, by the field that selects it.
    let mut added = BTreeMap::new();
    for (collection, id, action, field, selector) in [
        ("schemas", "schema-id", "add-schema", "schema", "schema-id"),
        ("partition-specs", "spec-id", "add-spec", "spec", "spec-id"),
        (
            "sort-orders",
            "order-id",
            "add-sort-order",
            "sort-order",
            "sort-order-id",
        ),
    ] {
        for item in items(next, collection) {
            match items(base, collection).find(|prior| prior[id] == item[id]) {
                None => {
                    updates.push(json!({"action": action, (field): item}));
                    added.insert(selector, &item[id]);
                }
                Some(prior) if prior == item => {}
                Some(_) => exn::bail!(IoError::internal(format!(
                    "Iceberg commit changes the definition of an existing {id}"
                ))),
            }
        }
    }
    for (key, action, field) in [
        ("current-schema-id", "set-current-schema", "schema-id"),
        ("default-spec-id", "set-default-spec", "spec-id"),
        (
            "default-sort-order-id",
            "set-default-sort-order",
            "sort-order-id",
        ),
    ] {
        if base[key] != next[key] {
            // A catalog may file an added definition under the ID of an equal earlier one.
            // It resolves -1 to whatever ID it gave the last definition of this kind.
            let id = if added.get(field) == Some(&&next[key]) {
                json!(-1)
            } else {
                next[key].clone()
            };
            updates.push(json!({"action": action, (field): id}));
        }
    }
    let empty = Map::new();
    let before = base["properties"].as_object().unwrap_or(&empty);
    let after = next["properties"].as_object().unwrap_or(&empty);
    let changed: Map<String, Value> = after
        .iter()
        .filter(|(key, value)| before.get(*key) != Some(*value))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !changed.is_empty() {
        updates.push(json!({"action": "set-properties", "updates": changed}));
    }
    let removed: Vec<&String> = before
        .keys()
        .filter(|key| !after.contains_key(*key))
        .collect();
    if !removed.is_empty() {
        updates.push(json!({"action": "remove-properties", "removals": removed}));
    }
    let ids = |metadata| -> BTreeSet<i64> {
        items(metadata, "snapshots")
            .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
            .collect()
    };
    let (known, kept) = (ids(base), ids(next));
    for snapshot in items(next, "snapshots") {
        if !snapshot["snapshot-id"]
            .as_i64()
            .is_some_and(|id| known.contains(&id))
        {
            updates.push(json!({"action": "add-snapshot", "snapshot": snapshot}));
        }
    }
    let (before, after) = (refs(base), refs(next));
    for (name, reference) in &after {
        if before.get(name) != Some(reference) {
            let mut update = reference.clone();
            update["action"] = json!("set-snapshot-ref");
            update["ref-name"] = json!(name);
            updates.push(update);
        }
    }
    for name in before.keys().filter(|name| !after.contains_key(*name)) {
        updates.push(json!({"action": "remove-snapshot-ref", "ref-name": name}));
    }
    let expired: Vec<i64> = known.difference(&kept).copied().collect();
    if !expired.is_empty() {
        updates.push(json!({"action": "remove-snapshots", "snapshot-ids": expired}));
    }
    Ok(updates)
}
