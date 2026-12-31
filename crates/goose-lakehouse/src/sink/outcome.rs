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

//! The settled result of an atomic publication.

use crate::IoError;

/// What is known about a publication after its commit request returned.
///
/// Files written for the publication may be deleted only on [`Self::NotCommitted`]. The
/// published state may refer to them in both other cases.
#[derive(Debug)]
#[must_use]
pub enum CommitOutcome<T = ()> {
    Committed(T),
    /// The published state does not and will not include this commit.
    NotCommitted(exn::Exn<IoError>),
    /// The commit may have taken effect, or may still do so.
    Unknown(exn::Exn<IoError>),
}

impl<T> CommitOutcome<T> {
    pub fn into_result(self) -> exn::Result<T, IoError> {
        match self {
            Self::Committed(value) => Ok(value),
            Self::NotCommitted(error) => Err(error),
            Self::Unknown(error) if error.code == goose_ir::ErrorCode::CommitUnknown => Err(error),
            Self::Unknown(error) => {
                let detail = error.message.clone();
                Err(error.raise(IoError::commit_unknown(format!(
                    "Commit outcome unknown: {detail}"
                ))))
            }
        }
    }

    pub fn map<U>(self, f: impl FnOnce(T) -> U) -> CommitOutcome<U> {
        match self {
            Self::Committed(value) => CommitOutcome::Committed(f(value)),
            Self::NotCommitted(error) => CommitOutcome::NotCommitted(error),
            Self::Unknown(error) => CommitOutcome::Unknown(error),
        }
    }
}
