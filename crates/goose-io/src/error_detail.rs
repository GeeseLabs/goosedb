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

//! Typed facts attached as frames below an [`IoError`], for callers that decide on more than its
//! code.

use std::fmt;

use crate::IoError;

/// Why object storage found nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageErrorDetail {
    /// The bucket or container itself does not exist, as opposed to an object or prefix in it.
    MissingBucketOrContainer,
}

impl fmt::Display for StorageErrorDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingBucketOrContainer => f.write_str("Bucket or container does not exist"),
        }
    }
}

impl std::error::Error for StorageErrorDetail {}

/// The status and `error.type` of a failed Iceberg REST response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestErrorDetail {
    pub status: u16,
    pub error_type: Option<String>,
}

impl fmt::Display for RestErrorDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Iceberg REST status {}", self.status)?;
        match &self.error_type {
            Some(error_type) => write!(f, " ({error_type})"),
            None => Ok(()),
        }
    }
}

impl std::error::Error for RestErrorDetail {}

/// The first detail of type `T` attached to `error`.
pub fn error_detail<T: std::error::Error + Send + Sync + 'static>(
    error: &exn::Exn<IoError>,
) -> Option<&T> {
    fn find<T: std::error::Error + Send + Sync + 'static>(frame: &exn::Frame) -> Option<&T> {
        frame
            .error()
            .downcast_ref::<T>()
            .or_else(|| frame.children().iter().find_map(find))
    }
    find(error.frame())
}

pub fn is_missing_bucket_or_container(error: &exn::Exn<IoError>) -> bool {
    error_detail(error) == Some(&StorageErrorDetail::MissingBucketOrContainer)
}

/// Whether a catalog refused a staged creation as such. A local error carries no response, and a
/// response that names another cause is not about staging.
pub(crate) fn is_rest_stage_create_unsupported(error: &exn::Exn<IoError>) -> bool {
    if matches!(
        error.code,
        goose_ir::ErrorCode::AuthRequired | goose_ir::ErrorCode::AccessDenied
    ) {
        return false;
    }
    let Some(detail) = error_detail::<RestErrorDetail>(error) else {
        return false;
    };
    match detail.status {
        405 | 406 | 501 => true,
        400 | 422 => !matches!(
            detail.error_type.as_deref(),
            Some(
                "AlreadyExistsException"
                    | "NoSuchTableException"
                    | "NoSuchNamespaceException"
                    | "NotAuthorizedException"
                    | "ForbiddenException"
                    | "ValidationException"
            )
        ),
        401 | 403 | 404 | 409 => false,
        _ => detail.error_type.as_deref() == Some("UnsupportedOperationException"),
    }
}
