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
use goose_ir::ErrorCode;
use goose_ir::ErrorContext;
use goose_ir::ErrorReport;
use goose_ir::IrError;
use goose_vector::IoError;
use goose_vector::VectorError;
use goose_vector::report_from_exn_frame;

use crate::error::ExecError;

pub mod cluster;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod dispatch;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod dispatch;
pub mod event_dag;

pub mod partition_store;
pub mod protocol;
pub mod pull_stream;
pub mod range_sort;
pub(crate) mod result_stream;
pub mod runtime_filter_codec;
pub mod shuffle_reservoir;
pub(crate) mod slots;
pub use slots::SlotAction;
pub use slots::worker_capacity;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod stage_sessions;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod stage_sessions;
pub mod transport;
pub mod work_lease;

pub use cluster::Coordinator;
pub use cluster::WorkerNode;
pub use cluster::WorkerTunnelDispatcher;
pub use cluster::verify_plan_layouts;
pub use dispatch::DispatchEvent;
pub use dispatch::DispatchObserver;

pub(crate) mod inbox;
pub(crate) mod packed;
pub(crate) mod shuffle;

/// Typed error for distributed stage execution and wire RPCs, carrying an optional
/// bounded `ErrorReport` so `exn` cause chains and execution origin survive wire/thread boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DistributedError {
    pub code: ErrorCode,
    pub message: String,
    pub report: Option<Box<ErrorReport>>,
}

impl DistributedError {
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

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn memory_limit(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MemoryLimitExceeded, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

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

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_exec_value(err: &ExecError) -> Self {
        let mut out = Self::new(err.code, err.message.clone());
        out.report = err.report.clone();
        out
    }

    pub fn from_exec_exn(err: &Exn<ExecError>) -> Self {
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

impl From<IrError> for DistributedError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for DistributedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DistributedError {}
