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

//! Publication of table writes and maintenance actions through the catalog they are bound to.

use goose_ir::CommitPrecondition;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use crate::iceberg::rest_table::RestCommit;
use crate::iceberg::rest_table::RestTable;
use crate::iceberg::rest_table::commit_backoff;
use crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use crate::iceberg::s3_cas_catalog::S3CasCommit;
use crate::iceberg::s3_cas_catalog::S3CasTableTarget;
use crate::iceberg::writer::serialize_iceberg_metadata_json;
use crate::sink::outcome::CommitOutcome;

/// Rebase rules applied when opening a bound catalog table whose pointer advanced since bind time.
#[derive(Clone, Copy)]
pub(crate) struct CatalogRebasePolicy<'a> {
    /// Allow rebasing onto any newer revision with the same table identity, schema, and partition
    /// spec (used by unpinned `Append` writes).
    pub(crate) same_layout: bool,
    /// Optional optimistic CAS precondition allowing pure physical `replace` compaction chains.
    pub(crate) expected_snapshot: CommitPrecondition,
    /// Optional `goose.idempotency_key` allowing an already-landed commit to resolve idempotently.
    pub(crate) idempotency_key: Option<&'a str>,
}

impl CatalogRebasePolicy<'_> {
    pub(crate) const STRICT: Self = Self {
        same_layout: false,
        expected_snapshot: CommitPrecondition::Unchecked,
        idempotency_key: None,
    };
}

pub(crate) enum CatalogCommit {
    S3Cas(S3CasCommit),
    Rest(RestCommit),
}

impl CatalogCommit {
    /// Opens the revision a write is bound to. Any change since binding is a conflict.
    pub(crate) fn open(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_with_policy(target, location, credentials, CatalogRebasePolicy::STRICT)
    }

    /// Like [`Self::open`], governed by `policy` when the catalog pointer moved since binding.
    pub(crate) fn open_with_policy(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        policy: CatalogRebasePolicy<'_>,
    ) -> exn::Result<Self, IoError> {
        match target.kind {
            IcebergCatalogKind::Rest => {
                RestCommit::open(target, location, credentials, policy).map(Self::Rest)
            }
            IcebergCatalogKind::Directory | IcebergCatalogKind::S3Cas => {
                S3CasCommit::open(target, location, credentials, policy).map(Self::S3Cas)
            }
        }
    }

    /// Like [`Self::open`], but lets a metadata change start from a newer revision of the same
    /// table even when concurrent commits changed its schema or partition spec.
    pub(crate) fn open_altered(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        match target.kind {
            IcebergCatalogKind::Rest => RestCommit::open(
                target,
                location,
                credentials,
                CatalogRebasePolicy {
                    same_layout: true,
                    ..CatalogRebasePolicy::STRICT
                },
            )
            .map(Self::Rest),
            IcebergCatalogKind::Directory | IcebergCatalogKind::S3Cas => {
                S3CasCommit::open_altered(target, location, credentials).map(Self::S3Cas)
            }
        }
    }

    /// Repeats the ownership check for `origin` within a pointer update. Commits to a REST
    /// catalog check it while preparing each attempt and pin the revision they checked.
    pub(crate) fn with_write_origin(self, origin: &WriteOriginWire) -> Self {
        match self {
            Self::S3Cas(commit) => Self::S3Cas(commit.with_write_origin(origin)),
            rest => rest,
        }
    }

    pub(crate) fn existing(
        &self,
    ) -> exn::Result<Option<(u64, String, IcebergTableMetadata)>, IoError> {
        match self {
            Self::S3Cas(commit) => commit.existing(),
            Self::Rest(commit) => Ok(commit.existing()),
        }
    }

    /// Replaces the base revision of a metadata change after a conflict, even if the columns
    /// changed. A dropped or recreated table is final.
    pub(crate) fn reload_altered(&mut self) -> exn::Result<(), IoError> {
        match self {
            Self::S3Cas(commit) => commit.reload_altered(),
            Self::Rest(commit) => commit.reload(),
        }
    }

    /// Publishes serialized table metadata and returns the location of its metadata file.
    pub(crate) fn publish(&self, bytes: Vec<u8>) -> exn::Result<String, IoError> {
        match self {
            Self::S3Cas(commit) => commit.publish(bytes),
            Self::Rest(commit) => commit.publish(&bytes),
        }
    }

    /// Like [`Self::publish`], and on an error decides whether the metadata was published.
    pub(crate) fn publish_outcome(
        &self,
        bytes: Vec<u8>,
        snapshot_id: Option<i64>,
    ) -> CommitOutcome<String> {
        match self {
            Self::S3Cas(commit) => commit.publish_outcome(bytes, snapshot_id),
            // The REST commit already looks for its snapshot after a conflict or a lost response.
            Self::Rest(commit) => match commit.publish(&bytes) {
                Ok(location) => CommitOutcome::Committed(location),
                Err(error) if error.code == goose_ir::ErrorCode::CommitUnknown => {
                    CommitOutcome::Unknown(error)
                }
                Err(error) => CommitOutcome::NotCommitted(error),
            },
        }
    }
}

/// Identifies the catalog table whose commits publish a maintenance action.
#[derive(Clone, Debug)]
pub enum CatalogTableTarget {
    S3Cas(S3CasTableTarget),
    Rest(Box<RestTable>),
}

impl From<&Self> for CatalogTableTarget {
    fn from(target: &Self) -> Self {
        target.clone()
    }
}

impl From<&S3CasTableTarget> for CatalogTableTarget {
    fn from(target: &S3CasTableTarget) -> Self {
        Self::S3Cas(target.clone())
    }
}

/// The catalog revision a maintenance action loaded and its commit replaces.
pub(crate) enum CatalogBase {
    S3Cas {
        target: S3CasTableTarget,
        credentials: StorageCredentials,
        loaded: Box<goose_iceberg_catalog::s3_cas::LoadedTable>,
    },
    Rest(Box<RestCommit>),
}

impl CatalogBase {
    pub(crate) fn publish(
        &self,
        metadata: &IcebergTableMetadata,
        prior_log: Option<(i64, String)>,
        origin: &WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        match self {
            Self::S3Cas {
                target,
                credentials,
                loaded,
            } => publish_s3_cas_metadata(target, credentials, loaded, metadata, prior_log, origin),
            Self::Rest(commit) => {
                let bytes = serialize_iceberg_metadata_json(metadata, prior_log)?;
                commit.publish(&bytes).map(|_| ())
            }
        }
    }
}

/// Publishes through the catalog, which repeats the ownership check for `origin`
/// within its conditional update.
pub(crate) fn publish_s3_cas_metadata(
    target: &S3CasTableTarget,
    credentials: &StorageCredentials,
    loaded: &goose_iceberg_catalog::s3_cas::LoadedTable,
    metadata: &IcebergTableMetadata,
    prior_log: Option<(i64, String)>,
    origin: &WriteOriginWire,
) -> exn::Result<(), IoError> {
    let bytes = serialize_iceberg_metadata_json(metadata, prior_log)?;
    let parsed = goose_iceberg_spec::TableMetadata::parse(&bytes).map_err(|e| {
        IoError::data_corruption(format!("Invalid Iceberg metadata for S3-CAS commit: {e}"))
    })?;
    let catalog = S3CasCatalogAdapter::open_for_maintain(&target.warehouse, credentials.clone())?;
    catalog.commit_table_from_loaded_with_origin(
        &target.namespace,
        &target.name,
        loaded,
        &parsed,
        origin,
    )?;
    Ok(())
}

/// Result of a maintenance commit against the revision it was built on.
pub(crate) enum Attempt<T> {
    Done(T),
    /// Another writer committed to the table first and nothing was published. The action
    /// can run again on the current table.
    Overtaken(exn::Exn<IoError>),
}

/// Runs a maintenance action again on the current table each time another writer overtakes its
/// commit, up to a bounded number of attempts.
pub(crate) fn retry_overtaken<T>(
    mut action: impl FnMut() -> exn::Result<Attempt<T>, IoError>,
) -> exn::Result<T, IoError> {
    let mut attempt = 0;
    loop {
        match action()? {
            Attempt::Done(value) => return Ok(value),
            Attempt::Overtaken(error) if attempt + 1 == MAX_COMMIT_ATTEMPTS => return Err(error),
            Attempt::Overtaken(_) => commit_backoff(attempt)?,
        }
        attempt += 1;
    }
}
