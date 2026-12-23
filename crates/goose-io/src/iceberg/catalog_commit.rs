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

//! Publication of a table write through the catalog its statement was bound to.

use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use super::metadata::IcebergTableMetadata;
use super::rest_table::RestCommit;
use super::s3_cas_catalog::S3CasCommit;
use crate::credentials::StorageCredentials;
use crate::error::IoError;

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
        Self::open_with(target, location, credentials, false)
    }

    /// Like [`Self::open`], but lets a write that `rebase`s start from a newer revision of the
    /// same table.
    pub(crate) fn open_with(
        target: &IcebergCatalogWrite,
        location: &str,
        credentials: &StorageCredentials,
        rebase: bool,
    ) -> exn::Result<Self, IoError> {
        match target.kind {
            IcebergCatalogKind::Rest => {
                RestCommit::open(target, location, credentials, rebase).map(Self::Rest)
            }
            IcebergCatalogKind::Directory | IcebergCatalogKind::S3Cas => {
                S3CasCommit::open(target, location, credentials, rebase).map(Self::S3Cas)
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
            IcebergCatalogKind::Rest => {
                RestCommit::open(target, location, credentials, true).map(Self::Rest)
            }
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
}
