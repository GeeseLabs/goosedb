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

//! Shared meet-semilattice execution resource ceilings and spill-storage targets used across
//! workspace specs, principal quotas, session sandboxes, and control-plane job execution.

use std::path::PathBuf;

/// Takes the stricter (smaller) of two optional upper bounds, where `None` means unbounded.
#[inline]
pub const fn clamp_limit(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(x), Some(y)) => {
            if x < y {
                Some(x)
            } else {
                Some(y)
            }
        }
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// Monotonic numeric resource limits for a query or session.
///
/// Each field is an optional upper bound where `None` means unbounded. Combining two descriptors
/// with [`Self::clamp`] computes the component-wise minimum so callers, workspaces, quotas, and
/// sandboxes can only tighten an existing ceiling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExecutionLimits {
    pub max_scan_bytes: Option<u64>,
    pub max_memory_bytes: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub max_recursion_depth: Option<u64>,
}

impl ExecutionLimits {
    /// Returns true if any numeric resource ceiling is set.
    pub const fn has_any(self) -> bool {
        self.max_scan_bytes.is_some()
            || self.max_memory_bytes.is_some()
            || self.timeout_ms.is_some()
            || self.max_recursion_depth.is_some()
    }

    /// Returns true if either scan-byte or timeout enforcement is active.
    pub const fn has_scan_or_timeout(self) -> bool {
        self.max_scan_bytes.is_some() || self.timeout_ms.is_some()
    }

    /// Component-wise meet (`min`) of two limit descriptors.
    pub const fn clamp(self, other: Self) -> Self {
        Self {
            max_scan_bytes: clamp_limit(self.max_scan_bytes, other.max_scan_bytes),
            max_memory_bytes: clamp_limit(self.max_memory_bytes, other.max_memory_bytes),
            timeout_ms: clamp_limit(self.timeout_ms, other.timeout_ms),
            max_recursion_depth: clamp_limit(self.max_recursion_depth, other.max_recursion_depth),
        }
    }

    /// Tightens `self` in place against `other`.
    pub fn clamp_in_place(&mut self, other: Self) {
        *self = self.clamp(other);
    }

    /// Tightens `max_scan_bytes`, `max_memory_bytes`, and `timeout_ms` against `other` without
    /// altering `max_recursion_depth` (which handles `0` as "unlimited" separately).
    pub const fn clamp_resource_budgets(self, other: Self) -> Self {
        Self {
            max_scan_bytes: clamp_limit(self.max_scan_bytes, other.max_scan_bytes),
            max_memory_bytes: clamp_limit(self.max_memory_bytes, other.max_memory_bytes),
            timeout_ms: clamp_limit(self.timeout_ms, other.timeout_ms),
            max_recursion_depth: self.max_recursion_depth,
        }
    }

    /// Returns `self.max_recursion_depth` filtered to strictly positive ceilings (ignoring `0`).
    pub fn positive_recursion_depth(self) -> Option<u64> {
        self.max_recursion_depth.filter(|&v| v > 0)
    }

    /// Clamps a requested `max_recursion_depth` against a positive ceiling or restricted default.
    /// `0` (unlimited) is never permitted when a positive ceiling exists or in restricted contexts.
    pub fn clamp_recursion_depth(
        requested: Option<u64>,
        ceiling: Option<u64>,
        restricted_default: Option<u64>,
    ) -> Option<u64> {
        let cap = ceiling.filter(|&v| v > 0).or(restricted_default);
        match (requested, cap) {
            (Some(0), Some(cap)) => Some(cap),
            (Some(0), None) => Some(0),
            (Some(req), Some(cap)) => Some(req.min(cap)),
            (Some(req), None) => Some(req),
            (None, Some(cap)) => Some(cap),
            (None, None) => None,
        }
    }
}

/// Local and remote external-spill locations shared across session snapshots, storage providers,
/// and control-plane configurations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpillTargets {
    pub spill_dir: Option<PathBuf>,
    pub remote_spill_uri: Option<String>,
}

impl SpillTargets {
    pub fn new(spill_dir: Option<PathBuf>, remote_spill_uri: Option<String>) -> Self {
        Self {
            spill_dir,
            remote_spill_uri,
        }
    }

    pub const fn is_enabled(&self) -> bool {
        self.spill_dir.is_some() || self.remote_spill_uri.is_some()
    }
}
