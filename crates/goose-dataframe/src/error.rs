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

use std::fmt;

use exn::Exn;
use goose_exec::DistributedError;
use goose_exec::ExecError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_ir::ErrorReport;
use goose_ir::IrError;
use goose_sql::SqlError;
use goose_vector::VectorError;
use goose_vector::report_from_exn_frame;

/// Structured DataFrame / SessionContext error carrying a typed `ErrorCode`.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFrameError {
    pub code: ErrorCode,
    pub message: String,
    #[doc(hidden)]
    pub sql_error: Option<Box<SqlError>>,
    #[doc(hidden)]
    pub report: Option<Box<ErrorReport>>,
}

macro_rules! from_crate_error {
    ($fn_name:ident, $err_ty:ty) => {
        pub(crate) fn $fn_name(err: Exn<$err_ty>) -> Exn<Self> {
            let code = err.code;
            let message = err.message.clone();
            let report = report_from_exn_frame(code, message.clone(), err.frame());
            err.raise(Self::new(code, message).with_report(report))
        }
    };
}

const SCAN_BUDGET_HINT_SUFFIX: &str = " (hint: narrow the scan with predicates or LIMIT, or raise limits.max_scan in Goosefile.toml, pass --max-scan-bytes, or select a larger --profile)";

fn attach_scan_budget_hint(code: ErrorCode, mut message: String) -> String {
    if code == ErrorCode::QuotaExceeded
        && message.contains("max_scan_bytes")
        && !message.contains("limits.max_scan")
    {
        message.push_str(SCAN_BUDGET_HINT_SUFFIX);
    }
    message
}

impl DataFrameError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        let message = attach_scan_budget_hint(code, message.into());
        Self {
            code,
            message,
            sql_error: None,
            report: None,
        }
    }

    #[doc(hidden)]
    pub fn with_report(mut self, mut report: ErrorReport) -> Self {
        report.enforce_bounds();
        self.report = Some(Box::new(report));
        self
    }

    #[doc(hidden)]
    pub fn error_report(&self) -> ErrorReport {
        self.report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ErrorReport::new(self.code, self.message.clone()))
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AccessDenied, message)
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TypeMismatch, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub(crate) fn from_sql(err: Exn<SqlError>) -> Exn<Self> {
        let sql = (*err).clone();
        let message = sql.to_string();
        let report = report_from_exn_frame(sql.code, message.clone(), err.frame());
        err.raise(Self {
            code: sql.code,
            message,
            sql_error: Some(Box::new(sql)),
            report: Some(Box::new(report)),
        })
    }

    pub(crate) fn remap_sql(
        err: Exn<Self>,
        source: &str,
        map: impl Fn(goose_ir::SourceSpan) -> goose_ir::SourceSpan,
    ) -> Exn<Self> {
        let Some(sql) = err.sql_error.as_deref().filter(|e| e.span.is_some()) else {
            return err;
        };
        let sql = sql.clone().remap(source, map);
        let report = err.report.clone();
        err.raise(Self {
            code: sql.code,
            message: sql.to_string(),
            sql_error: Some(Box::new(sql)),
            report,
        })
    }

    #[doc(hidden)]
    pub fn from_exec(err: Exn<ExecError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = err
            .report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| report_from_exn_frame(code, message.clone(), err.frame()));
        err.raise(Self::new(code, message).with_report(report))
    }

    pub(crate) fn from_distributed(err: Exn<DistributedError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = err
            .report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| report_from_exn_frame(code, message.clone(), err.frame()));
        err.raise(Self::new(code, message).with_report(report))
    }

    from_crate_error!(from_io, IoError);
    from_crate_error!(from_vector, VectorError);
}

#[doc(hidden)]
impl From<IrError> for DataFrameError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for DataFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DataFrameError {}
