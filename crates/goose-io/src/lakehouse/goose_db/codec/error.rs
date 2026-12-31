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

//! Error translation between standalone `goose_format::FormatError` and engine `IoError`.

use exn::Exn;
use exn::Result;
use goose_format::FormatError;
use goose_format::FormatErrorKind;

use crate::IoError;

pub(crate) fn format_to_io(err: FormatError) -> IoError {
    match err.kind {
        FormatErrorKind::DataCorruption => IoError::data_corruption(err.message),
        FormatErrorKind::InvalidInput => IoError::invalid_sql(err.message),
        FormatErrorKind::Overflow => IoError::overflow(err.message),
        FormatErrorKind::NotFound => IoError::table_not_found(err.message),
        FormatErrorKind::AccessDenied => IoError::auth_required(err.message),
        FormatErrorKind::Transport => IoError::transport(err.message),
        FormatErrorKind::Internal => IoError::internal(err.message),
    }
}

pub(crate) fn format_exn_to_io(err: Exn<FormatError>) -> Exn<IoError> {
    let detail = format_to_io((*err).clone());
    err.raise(detail)
}

pub(crate) trait FormatResultExt<T> {
    fn into_io(self) -> Result<T, IoError>;
}

impl<T> FormatResultExt<T> for Result<T, FormatError> {
    #[inline]
    fn into_io(self) -> Result<T, IoError> {
        self.map_err(format_exn_to_io)
    }
}
