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

//! Reproducible fixed-seed 8-workload `cargo x bench` performance regression suite with checksum
//! verification and JSON baseline gating, alongside Star Schema Benchmark and ETL drivers.

pub mod adaptive;
pub mod primitives_exec;
#[cfg(feature = "test-utils")]
pub mod primitives_sv;
pub mod ssb;
pub mod stats;
pub mod suite;

use std::fmt;
use std::path::Path;

use exn::Exn;
use goose_dataframe::DataFrameError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_test_utils::TestUtilError;
use goose_vector::VectorError;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BenchError {
    pub code: ErrorCode,
    pub message: String,
}

impl BenchError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_dataframe(err: Exn<DataFrameError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }

    pub fn from_test_util(err: Exn<TestUtilError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }
}

impl fmt::Display for BenchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BenchError {}

pub fn next_arg<'a>(
    args: &'a [String],
    i: &mut usize,
    flag: &str,
) -> exn::Result<&'a str, BenchError> {
    *i += 1;
    args.get(*i)
        .map(String::as_str)
        .ok_or_else(|| BenchError::internal(format!("Missing value for {flag}")).into())
}

pub fn parse_next_arg<T: std::str::FromStr>(
    args: &[String],
    i: &mut usize,
    flag: &str,
) -> exn::Result<T, BenchError>
where
    T::Err: std::fmt::Display,
{
    let raw = next_arg(args, i, flag)?;
    raw.parse::<T>()
        .map_err(|e| BenchError::internal(format!("Invalid {flag}: {e}")).into())
}

/// Serializes `value` as pretty JSON to `path`, creating non-empty parent directories first.
pub fn write_json_pretty<T: Serialize>(path: &Path, value: &T) -> exn::Result<(), BenchError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            BenchError::internal(format!("Failed to create {}: {e}", parent.display()))
        })?;
    }
    let body = serde_json::to_string_pretty(value)
        .map_err(|e| BenchError::internal(format!("Failed to serialize JSON: {e}")))?;
    std::fs::write(path, body)
        .map_err(|e| BenchError::internal(format!("Failed to write {}: {e}", path.display())))?;
    Ok(())
}
