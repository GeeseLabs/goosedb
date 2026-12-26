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

//! Monotonic per-session sandbox de-escalation (`SET sandbox_*`, `SET sandbox_lock = true`,
//! `SHOW sandbox`).
//!
//! Transitions form a strict meet-semilattice: once enabled or tightened, no subsequent SQL
//! statement can relax a sandbox restriction, and `SET sandbox_lock = true` permanently seals
//! the sandbox for the session and all forked child contexts.

use goose_ir::ScalarValue;
use goose_sql::SandboxSetting;
use goose_sql::SandboxUpdate;

use crate::DataFrameError;

/// Effective sandbox limits combining session sandbox state with any host or workspace ceilings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SandboxEffective {
    pub read_only: bool,
    pub deny_local: bool,
    pub max_scan_bytes: Option<u64>,
    pub max_memory_bytes: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub max_recursion_depth: Option<u64>,
}

/// Monotonic sandbox state attached to a `SessionContext` and preserved across forks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionSandbox {
    pub read_only: bool,
    pub deny_local: bool,
    pub max_scan_bytes: Option<u64>,
    pub max_memory_bytes: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub max_recursion_depth: Option<u64>,
    pub locked: bool,
}

fn opt_min(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    a.into_iter().chain(b).min()
}

fn opt_display(value: Option<u64>) -> String {
    value.map_or_else(|| "unbounded".to_owned(), |v| v.to_string())
}

impl SessionSandbox {
    /// Returns true if execution-time scan or timeout budgets must be entered even without a
    /// bound workspace.
    pub const fn has_execution_limits(&self) -> bool {
        self.max_scan_bytes.is_some() || self.timeout_ms.is_some()
    }

    /// Returns true if any execution limit is active in this sandbox, requiring callers to bypass
    /// uncapped shared result caches so limits are always enforced faithfully.
    pub const fn bypasses_result_cache(&self) -> bool {
        self.max_scan_bytes.is_some()
            || self.max_memory_bytes.is_some()
            || self.timeout_ms.is_some()
            || self.max_recursion_depth.is_some()
    }

    /// Monotonically merges `other` into `self` using the meet-semilattice join (`OR` for
    /// restrictions/lock, `min` for numeric caps).
    pub fn merge(&mut self, other: Self) {
        self.read_only |= other.read_only;
        self.deny_local |= other.deny_local;
        self.max_scan_bytes = opt_min(self.max_scan_bytes, other.max_scan_bytes);
        self.max_memory_bytes = opt_min(self.max_memory_bytes, other.max_memory_bytes);
        self.timeout_ms = opt_min(self.timeout_ms, other.timeout_ms);
        self.max_recursion_depth = opt_min(self.max_recursion_depth, other.max_recursion_depth);
        self.locked |= other.locked;
    }

    /// Applies one monotonic sandbox update against the session's current effective bounds.
    pub fn apply(
        &mut self,
        update: SandboxUpdate,
        effective: SandboxEffective,
    ) -> exn::Result<(), DataFrameError> {
        match update {
            SandboxUpdate::Reset(setting) => {
                exn::bail!(DataFrameError::access_denied(format!(
                    "Cannot reset monotonic sandbox setting '{}'",
                    setting.as_str()
                )));
            }
            SandboxUpdate::Lock(false) => {
                if self.locked {
                    exn::bail!(DataFrameError::access_denied(
                        "Sandbox is locked and cannot be unlocked"
                    ));
                }
                return Ok(());
            }
            SandboxUpdate::Lock(true) => {
                self.read_only |= effective.read_only;
                self.deny_local |= effective.deny_local;
                self.max_scan_bytes = opt_min(self.max_scan_bytes, effective.max_scan_bytes);
                self.max_memory_bytes = opt_min(self.max_memory_bytes, effective.max_memory_bytes);
                self.timeout_ms = opt_min(self.timeout_ms, effective.timeout_ms);
                self.max_recursion_depth =
                    opt_min(self.max_recursion_depth, effective.max_recursion_depth);
                self.locked = true;
                return Ok(());
            }
            _ => {}
        }

        if self.locked {
            let setting = match update {
                SandboxUpdate::ReadOnly(_) => SandboxSetting::ReadOnly,
                SandboxUpdate::DenyLocal(_) => SandboxSetting::DenyLocal,
                SandboxUpdate::MaxScanBytes(_) => SandboxSetting::MaxScanBytes,
                SandboxUpdate::MaxMemory(_) => SandboxSetting::MaxMemory,
                SandboxUpdate::TimeoutMs(_) => SandboxSetting::TimeoutMs,
                SandboxUpdate::MaxRecursionDepth(_) => SandboxSetting::MaxRecursionDepth,
                SandboxUpdate::Lock(_) | SandboxUpdate::Reset(_) => unreachable!(),
            };
            exn::bail!(DataFrameError::access_denied(format!(
                "Sandbox is locked; cannot modify '{}'",
                setting.as_str()
            )));
        }

        match update {
            SandboxUpdate::ReadOnly(true) => {
                self.read_only = true;
            }
            SandboxUpdate::ReadOnly(false) => {
                if self.read_only || effective.read_only {
                    exn::bail!(DataFrameError::access_denied(
                        "Cannot relax sandbox_read_only once enabled"
                    ));
                }
            }
            SandboxUpdate::DenyLocal(true) => {
                self.deny_local = true;
            }
            SandboxUpdate::DenyLocal(false) => {
                if self.deny_local || effective.deny_local {
                    exn::bail!(DataFrameError::access_denied(
                        "Cannot relax sandbox_deny_local once enabled"
                    ));
                }
            }
            SandboxUpdate::MaxScanBytes(limit) => {
                let current = opt_min(self.max_scan_bytes, effective.max_scan_bytes);
                if let Some(cur) = current
                    && limit > cur
                {
                    exn::bail!(DataFrameError::access_denied(format!(
                        "Cannot raise sandbox_max_scan_bytes from {cur} to {limit}"
                    )));
                }
                self.max_scan_bytes = Some(limit);
            }
            SandboxUpdate::MaxMemory(limit) => {
                let current = opt_min(self.max_memory_bytes, effective.max_memory_bytes);
                if let Some(cur) = current
                    && limit > cur
                {
                    exn::bail!(DataFrameError::access_denied(format!(
                        "Cannot raise sandbox_max_memory from {cur} to {limit}"
                    )));
                }
                self.max_memory_bytes = Some(limit);
            }
            SandboxUpdate::TimeoutMs(limit) => {
                let current = opt_min(self.timeout_ms, effective.timeout_ms);
                if let Some(cur) = current
                    && limit > cur
                {
                    exn::bail!(DataFrameError::access_denied(format!(
                        "Cannot raise sandbox_timeout_ms from {cur} to {limit}"
                    )));
                }
                self.timeout_ms = Some(limit);
            }
            SandboxUpdate::MaxRecursionDepth(limit) => {
                let current = opt_min(self.max_recursion_depth, effective.max_recursion_depth);
                if let Some(cur) = current
                    && limit > cur
                {
                    exn::bail!(DataFrameError::access_denied(format!(
                        "Cannot raise sandbox_max_recursion_depth from {cur} to {limit}"
                    )));
                }
                self.max_recursion_depth = Some(limit);
            }
            SandboxUpdate::Lock(_) | SandboxUpdate::Reset(_) => unreachable!(),
        }
        Ok(())
    }

    /// Guards `SET [LOCAL] max_recursion_depth` and `RESET max_recursion_depth` against bypassing
    /// an active or locked sandbox ceiling.
    pub fn check_recursion_depth_change(
        &self,
        requested: Option<u64>,
        current_ceiling: Option<u64>,
        default_depth: u64,
    ) -> exn::Result<(), DataFrameError> {
        if self.locked {
            exn::bail!(DataFrameError::access_denied(
                "Sandbox is locked; cannot modify max_recursion_depth"
            ));
        }
        let Some(cap) = self.max_recursion_depth else {
            return Ok(());
        };
        let eff = opt_min(Some(cap), current_ceiling).unwrap_or(cap);
        match requested {
            None if default_depth > eff => exn::bail!(DataFrameError::access_denied(format!(
                "Cannot reset max_recursion_depth above sandbox ceiling {eff}"
            ))),
            Some(0) => exn::bail!(DataFrameError::access_denied(format!(
                "Cannot disable max_recursion_depth while sandbox ceiling {eff} is active"
            ))),
            Some(limit) if limit > eff => exn::bail!(DataFrameError::access_denied(format!(
                "Cannot raise max_recursion_depth from {eff} to {limit}"
            ))),
            _ => Ok(()),
        }
    }

    /// Formats the effective sandbox state for `SHOW sandbox` and `SET sandbox_*` output.
    pub fn rows(&self, effective: SandboxEffective) -> Vec<Vec<ScalarValue>> {
        let locked = self.locked;
        let row = |setting: SandboxSetting, value: String| {
            vec![
                ScalarValue::Utf8(setting.as_str().to_owned()),
                ScalarValue::Utf8(value),
                ScalarValue::Boolean(locked),
            ]
        };
        vec![
            row(
                SandboxSetting::ReadOnly,
                (self.read_only || effective.read_only).to_string(),
            ),
            row(
                SandboxSetting::DenyLocal,
                (self.deny_local || effective.deny_local).to_string(),
            ),
            row(
                SandboxSetting::MaxScanBytes,
                opt_display(opt_min(self.max_scan_bytes, effective.max_scan_bytes)),
            ),
            row(
                SandboxSetting::MaxMemory,
                opt_display(opt_min(self.max_memory_bytes, effective.max_memory_bytes)),
            ),
            row(
                SandboxSetting::TimeoutMs,
                opt_display(opt_min(self.timeout_ms, effective.timeout_ms)),
            ),
            row(
                SandboxSetting::MaxRecursionDepth,
                opt_display(opt_min(
                    self.max_recursion_depth,
                    effective.max_recursion_depth,
                )),
            ),
            row(SandboxSetting::Lock, locked.to_string()),
        ]
    }
}
