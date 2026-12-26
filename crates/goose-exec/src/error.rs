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
use goose_function::FunctionError;
use goose_ir::ErrorCode;
use goose_ir::ErrorContext;
use goose_ir::ErrorReport;
use goose_ir::IrError;
use goose_vector::IoError;
use goose_vector::VectorError;
use goose_vector::report_from_exn_frame;

/// Structured query execution and physical-planning error carrying a typed `ErrorCode`
/// and optional structured `ErrorReport` (origin context + bounded cause chain).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecError {
    pub code: ErrorCode,
    pub message: String,
    pub report: Option<Box<ErrorReport>>,
}

impl ExecError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            report: None,
        }
    }

    pub fn with_report(mut self, mut report: ErrorReport) -> Self {
        report.enforce_bounds();
        self.report = Some(Box::new(report));
        self
    }

    pub fn with_context(mut self, context: ErrorContext) -> Self {
        let report = self
            .report
            .get_or_insert_with(|| Box::new(ErrorReport::new(self.code, self.message.clone())));
        report.context.merge_missing(&context);
        self
    }

    pub fn error_report(&self) -> ErrorReport {
        self.report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ErrorReport::new(self.code, self.message.clone()))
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

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overflow, message)
    }

    pub fn division_by_zero(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DivisionByZero, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub fn memory_limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MemoryLimitExceeded, message)
    }

    pub fn memory_limit(message: impl Into<String>) -> Self {
        Self::memory_limit_exceeded(message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_function(err: Exn<FunctionError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_exec_exn(err: &Exn<Self>) -> Self {
        let report =
            err.report.as_deref().cloned().unwrap_or_else(|| {
                report_from_exn_frame(err.code, err.message.clone(), err.frame())
            });
        Self::new(err.code, err.message.clone()).with_report(report)
    }

    pub fn from_io_value(err: &IoError) -> Self {
        Self::new(err.code, err.message.clone())
    }

    pub fn from_io_exn(err: &Exn<IoError>) -> Self {
        let report = report_from_exn_frame(err.code, err.message.clone(), err.frame());
        Self::new(err.code, err.message.clone()).with_report(report)
    }

    pub fn from_vector_value(err: &VectorError) -> Self {
        Self::new(err.code, err.message.clone())
    }

    pub fn from_vector_exn(err: &Exn<VectorError>) -> Self {
        let report = report_from_exn_frame(err.code, err.message.clone(), err.frame());
        Self::new(err.code, err.message.clone()).with_report(report)
    }
}

impl From<IrError> for ExecError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ExecError {}
