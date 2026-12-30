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

//! Error mapping between `IoError` and the catalog crate.

use std::fmt;

use goose_iceberg_catalog::CatalogError;
use goose_iceberg_catalog::DurabilityUncertain;
use goose_iceberg_catalog::S3CasError;
use goose_ir::ErrorCode;

use crate::IoError;

// Some catalog calls flatten a store error into text. The code travels in front of the message
// between two control characters, and every message is stripped before it leaves this module.
const ENVELOPE_START: &str = "\u{1}goose-io-error:";
const ENVELOPE_END: char = '\u{2}';

#[derive(Debug)]
pub(super) struct IoErrBridge {
    code: ErrorCode,
    message: String,
}

impl fmt::Display for IoErrBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{ENVELOPE_START}{}{ENVELOPE_END}{}",
            self.code.as_str(),
            self.message
        )
    }
}

impl std::error::Error for IoErrBridge {}

pub(in crate::iceberg) fn io_to_anyhow(err: exn::Exn<IoError>) -> anyhow::Error {
    anyhow::Error::new(IoErrBridge {
        code: err.code,
        message: err.message.replace(['\u{1}', ENVELOPE_END], ""),
    })
}

/// Removes every envelope from `text` and returns the code of the first one.
pub(super) fn open_envelopes(text: &str) -> (Option<ErrorCode>, String) {
    let mut code = None;
    let mut message = String::with_capacity(text.len());
    let mut rest = text;
    while let Some((before, after)) = rest.split_once(ENVELOPE_START) {
        message.push_str(before);
        rest = after;
        if let Some((name, tail)) = after.split_once(ENVELOPE_END)
            && let Some(found) = ErrorCode::from_str_name(name)
        {
            code = code.or(Some(found));
            rest = tail;
        }
    }
    message.push_str(rest);
    (code, message.replace(['\u{1}', ENVELOPE_END], ""))
}

pub(super) fn is_catalog_error(err: &anyhow::Error) -> bool {
    err.is::<DurabilityUncertain>()
        || err
            .chain()
            .any(|cause| cause.is::<IoErrBridge>() || cause.is::<S3CasError>())
        || err.is::<CatalogError>()
}

pub(crate) fn is_namespace_already_exists(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::NamespaceAlreadyExists(_))
    )
}

pub(crate) fn is_table_not_found(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<S3CasError>(),
        Some(S3CasError::TableNotFound(_))
    )
}

pub(crate) fn is_view_not_found(err: &anyhow::Error) -> bool {
    matches!(
        err.downcast_ref::<CatalogError>(),
        Some(CatalogError::NotFound(_))
    )
}

/// Ensures an unresolved commit failure is surfaced as non-retryable [`ErrorCode::CommitUnknown`]
/// while preserving the original error frame as its cause.
pub(crate) fn ensure_commit_unknown(error: exn::Exn<IoError>) -> exn::Exn<IoError> {
    if error.code == ErrorCode::CommitUnknown {
        return error;
    }
    let detail = error.message.clone();
    error.raise(IoError::commit_unknown(format!(
        "Commit outcome unknown: {detail}"
    )))
}

pub(super) fn map_cas_error(err: anyhow::Error) -> exn::Exn<IoError> {
    let mut mapped = if err.is::<DurabilityUncertain>() {
        IoError::commit_unknown(format!("{err:#}"))
    } else if let Some(cas) = err
        .chain()
        .find_map(|cause| cause.downcast_ref::<S3CasError>())
    {
        map_s3_cas_error(cas)
    } else if let Some(bridge) = err
        .chain()
        .find_map(|cause| cause.downcast_ref::<IoErrBridge>())
    {
        IoError::new(bridge.code, bridge.message.clone())
    } else if let Some(catalog) = err.downcast_ref::<CatalogError>() {
        crate::iceberg::ownership::catalog_error(catalog)
    } else {
        IoError::internal(format!("{err:#}"))
    };
    mapped.message = open_envelopes(&mapped.message).1;
    mapped.into()
}

fn map_s3_cas_error(cas: &S3CasError) -> IoError {
    match cas {
        S3CasError::Uncertain(_) => IoError::commit_unknown(cas.to_string()),
        S3CasError::Ownership(catalog) => crate::iceberg::ownership::catalog_error(catalog),
        S3CasError::CommitConflict { .. }
        | S3CasError::NamespaceConflict { .. }
        | S3CasError::TableAlreadyExists(_)
        | S3CasError::NamespaceAlreadyExists(_) => IoError::cas_conflict(cas.to_string()),
        S3CasError::NotFound(_)
        | S3CasError::TableNotFound(_)
        | S3CasError::NamespaceNotFound(_) => IoError::table_not_found(cas.to_string()),
        S3CasError::NamespaceNotEmpty(_) | S3CasError::InvalidIdentifier(_) => {
            IoError::invalid_sql(cas.to_string())
        }
        S3CasError::CorruptPointer { .. } => IoError::data_corruption(cas.to_string()),
        S3CasError::Operation(detail) => IoError::new(
            open_envelopes(detail).0.unwrap_or(ErrorCode::Internal),
            detail.clone(),
        ),
    }
}
