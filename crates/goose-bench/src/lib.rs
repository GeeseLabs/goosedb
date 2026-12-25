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
pub mod primitives_sv;
pub mod suite;

// Share the binary's partitioning function without linking the dataset generator.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
#[path = "bin/ssb/shard.rs"]
pub mod ssb;

use std::fmt;

use exn::Exn;
use goose_dataframe::DataFrameError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_test_utils::TestUtilError;
use goose_vector::VectorError;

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
