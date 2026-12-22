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

//! Lightweight, deterministic fault-injection primitives for negative-path and
//! boundary regression tests.
//!
//! Keep helpers here thin and composable:
//! - [`TruncatingReader`] injects premature EOF or a deterministic [`io::Error`] after forwarding
//!   an exact byte budget (with optional short-read chunk caps).
//! - [`FailAfterNBytes`] and [`tight_memory_pool`] construct bounded [`MemoryPool`] instances for
//!   verifying reservation admission failure and leak-free rollback.
//! - [`truncation_cutoffs`] and [`budget_thresholds`] generate compact, deduplicated boundary
//!   matrices suitable for Stage-2 consolidated tests.

use std::io;
use std::io::Read;
use std::sync::Arc;

use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;

/// Fault injected by [`TruncatingReader`] once its byte allowance is exhausted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFault {
    /// Terminate the stream cleanly with premature EOF (`Ok(0)`).
    Eof,
    /// Return a deterministic [`io::Error`] on every subsequent non-empty read.
    IoError {
        kind: io::ErrorKind,
        message: String,
    },
}

/// [`Read`] adapter that forwards at most `max_bytes` from an inner reader before
/// injecting either premature EOF or a deterministic [`io::Error`].
#[derive(Debug)]
pub struct TruncatingReader<R> {
    inner: R,
    max_bytes: usize,
    bytes_read: usize,
    max_chunk: Option<usize>,
    fault: ReadFault,
    fault_triggered: bool,
}

impl<R> TruncatingReader<R> {
    /// Returns a reader that forwards at most `max_bytes` and then yields EOF.
    pub fn truncate_at(inner: R, max_bytes: usize) -> Self {
        Self {
            inner,
            max_bytes,
            bytes_read: 0,
            max_chunk: None,
            fault: ReadFault::Eof,
            fault_triggered: false,
        }
    }

    /// Returns a reader that forwards at most `max_bytes` and then fails with
    /// `io::Error::new(kind, message)` on the next non-empty read.
    pub fn fail_at(
        inner: R,
        max_bytes: usize,
        kind: io::ErrorKind,
        message: impl Into<String>,
    ) -> Self {
        Self {
            inner,
            max_bytes,
            bytes_read: 0,
            max_chunk: None,
            fault: ReadFault::IoError {
                kind,
                message: message.into(),
            },
            fault_triggered: false,
        }
    }

    /// Caps each forwarded read call to at most `max_chunk` bytes so callers are
    /// also exercised on short-read loops.
    ///
    /// # Panics
    ///
    /// Panics if `max_chunk == 0`.
    pub fn with_max_chunk(mut self, max_chunk: usize) -> Self {
        assert!(max_chunk > 0, "max_chunk must be positive");
        self.max_chunk = Some(max_chunk);
        self
    }

    /// Total bytes forwarded from the inner reader so far.
    pub fn bytes_read(&self) -> usize {
        self.bytes_read
    }

    /// Configured byte ceiling before the fault triggers.
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Whether a non-empty read has already hit the configured truncation/error
    /// boundary.
    pub fn fault_triggered(&self) -> bool {
        self.fault_triggered
    }

    pub fn get_ref(&self) -> &R {
        &self.inner
    }

    pub fn get_mut(&mut self) -> &mut R {
        &mut self.inner
    }

    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<R: Read> Read for TruncatingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let remaining = self.max_bytes.saturating_sub(self.bytes_read);
        if remaining == 0 {
            self.fault_triggered = true;
            return match &self.fault {
                ReadFault::Eof => Ok(0),
                ReadFault::IoError { kind, message } => Err(io::Error::new(*kind, message.clone())),
            };
        }
        let mut cap = buf.len().min(remaining);
        if let Some(chunk) = self.max_chunk {
            cap = cap.min(chunk);
        }
        let n = self.inner.read(&mut buf[..cap])?;
        self.bytes_read += n;
        Ok(n)
    }
}

/// Tight memory-budget harness backed by a bounded [`MemoryPool`].
///
/// Admits up to `budget_bytes` of live reservations and rejects growth past that
/// ceiling with `ErrorCode::MemoryLimitExceeded`. Call [`Self::assert_clean`] at
/// teardown to verify every reservation rolled back to zero.
#[derive(Debug)]
pub struct FailAfterNBytes {
    pool: Arc<MemoryPool>,
}

impl FailAfterNBytes {
    /// Creates a tight-budget harness capped at `budget_bytes`.
    pub fn new(budget_bytes: usize) -> Self {
        Self {
            pool: tight_memory_pool(budget_bytes),
        }
    }

    /// Returns a shared handle to the bounded [`MemoryPool`].
    pub fn pool(&self) -> Arc<MemoryPool> {
        Arc::clone(&self.pool)
    }

    /// Creates a [`MemoryReservation`] charged against this tight budget.
    pub fn reservation(&self, label: &'static str) -> MemoryReservation {
        MemoryReservation::new(Some(self.pool()), label)
    }

    pub fn budget_bytes(&self) -> usize {
        self.pool.limit_bytes()
    }

    pub fn reserved_bytes(&self) -> usize {
        self.pool.reserved_bytes()
    }

    pub fn peak_bytes(&self) -> usize {
        self.pool.peak_bytes()
    }

    /// Asserts that all reservations against this budget have been released.
    ///
    /// # Panics
    ///
    /// Panics if `reserved_bytes() != 0`.
    pub fn assert_clean(&self) {
        let reserved = self.reserved_bytes();
        assert_eq!(
            reserved,
            0,
            "tight memory budget leaked {reserved} reserved bytes (budget={}, peak={})",
            self.budget_bytes(),
            self.peak_bytes()
        );
    }
}

/// Constructs a bounded [`MemoryPool`] limited to `budget_bytes`.
pub fn tight_memory_pool(budget_bytes: usize) -> Arc<MemoryPool> {
    MemoryPool::new(budget_bytes)
}

/// Produces a compact, sorted, deduplicated list of truncation cutoffs strictly
/// smaller than `total_bytes` for compressed fault-injection matrices.
pub fn truncation_cutoffs(total_bytes: usize) -> Vec<usize> {
    if total_bytes == 0 {
        return Vec::new();
    }
    let candidates = [
        0,
        1,
        4,
        8,
        16,
        total_bytes / 2,
        total_bytes.saturating_sub(8),
        total_bytes.saturating_sub(1),
    ];
    let mut cutoffs: Vec<usize> = candidates
        .into_iter()
        .filter(|&c| c < total_bytes)
        .collect();
    cutoffs.sort_unstable();
    cutoffs.dedup();
    cutoffs
}

/// Produces a compact, sorted, deduplicated list of tight memory budgets spanning
/// `0` through `peak_bytes` for compressed reservation-failure matrices.
pub fn budget_thresholds(peak_bytes: usize) -> Vec<usize> {
    let mut thresholds = vec![
        0,
        peak_bytes / 8,
        peak_bytes / 4,
        peak_bytes / 2,
        peak_bytes.saturating_sub(1),
        peak_bytes,
    ];
    thresholds.sort_unstable();
    thresholds.dedup();
    thresholds
}
