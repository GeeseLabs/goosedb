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

//! Monotonic per-session sandbox de-escalation (`SET sandbox_*`, `SET sandbox_lock = true`)
//! and the session values behind `system.settings`.
//!
//! Transitions form a strict meet-semilattice: once enabled or tightened, no subsequent SQL
//! statement can relax a sandbox restriction, and `SET sandbox_lock = true` permanently seals
//! the sandbox for the session and all forked child contexts.

use std::sync::Arc;

use goose_io::TableSource;
use goose_ir::ScalarValue;
use goose_sql::SandboxSetting;
use goose_sql::SandboxUpdate;
use goose_sql::SessionSetting;

use super::SessionContext;
use super::information_schema::is_information_schema_table;
use crate::DataFrameError;

/// Effective sandbox limits combining session sandbox state with any host or workspace ceilings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct SandboxEffective {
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
    pub(super) fn apply(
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

    /// Returns the effective value of one sandbox setting as shown by `system.settings`.
    fn value(&self, setting: SandboxSetting, effective: SandboxEffective) -> String {
        match setting {
            SandboxSetting::ReadOnly => (self.read_only || effective.read_only).to_string(),
            SandboxSetting::DenyLocal => (self.deny_local || effective.deny_local).to_string(),
            SandboxSetting::MaxScanBytes => {
                opt_display(opt_min(self.max_scan_bytes, effective.max_scan_bytes))
            }
            SandboxSetting::MaxMemory => {
                opt_display(opt_min(self.max_memory_bytes, effective.max_memory_bytes))
            }
            SandboxSetting::TimeoutMs => {
                opt_display(opt_min(self.timeout_ms, effective.timeout_ms))
            }
            SandboxSetting::MaxRecursionDepth => opt_display(opt_min(
                self.max_recursion_depth,
                effective.max_recursion_depth,
            )),
            SandboxSetting::Lock => self.locked.to_string(),
        }
    }
}

/// One row of `system.settings` and of a `SET` result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSettingRow {
    pub name: &'static str,
    pub value: String,
    pub default_value: String,
    pub locked: bool,
    pub description: &'static str,
}

impl SessionSettingRow {
    pub(super) fn into_scalars(self) -> Vec<ScalarValue> {
        vec![
            ScalarValue::Utf8(self.name.to_owned()),
            ScalarValue::Utf8(self.value),
            ScalarValue::Utf8(self.default_value),
            ScalarValue::Boolean(self.locked),
            ScalarValue::Utf8(self.description.to_owned()),
        ]
    }
}

impl SessionContext {
    pub fn sandbox(&self) -> SessionSandbox {
        self.sandbox
    }

    pub(super) fn sandbox_effective(&self) -> SandboxEffective {
        let ws = self.runtime.workspace_limits();
        let mem = self
            .config
            .memory_limit_bytes
            .into_iter()
            .chain(self.config.remote_stage_memory_limit_bytes)
            .min()
            .map(|v| v as u64);
        let rec = self.max_recursion_ceiling;
        SandboxEffective {
            read_only: self.is_read_only(),
            deny_local: self.location_policy().is_local_denied(),
            max_scan_bytes: ws.max_scan_bytes,
            max_memory_bytes: mem,
            timeout_ms: ws.timeout_ms,
            max_recursion_depth: rec,
        }
    }

    /// Enforces `LocationPolicy` read checks on an already-registered table source when
    /// `SET sandbox_deny_local = true` (or local access denial) is active.
    pub(super) fn check_registered_source_policy(
        &self,
        name: &str,
        source: &dyn TableSource,
    ) -> exn::Result<(), goose_io::IoError> {
        if !self.sandbox.deny_local {
            return Ok(());
        }
        let policy = self.location_policy();
        if let Some(loc) = self.registered_table_location(name) {
            policy.check_read_path(loc)?;
        }
        if let Some(locs) = self.external_locations(name) {
            for loc in locs {
                policy.check_read_path(loc)?;
            }
        }
        let any = source.as_any();
        if let Some(parquet) = any.downcast_ref::<goose_io::ParquetTableSource>() {
            for key in parquet.keys() {
                policy.check_read_path(key)?;
            }
            for path in parquet.paths() {
                policy.check_read_path(&path.to_string_lossy())?;
            }
        } else if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
            for key in text.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(goose) = any.downcast_ref::<goose_io::GooseTableSource>() {
            for key in goose.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(avro) = any.downcast_ref::<goose_io::AvroTableSource>() {
            for key in avro.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(iceberg) = any.downcast_ref::<goose_io::IcebergTableSource>() {
            policy.check_read_path(iceberg.table_location())?;
            if let Some(meta) = iceberg.metadata_location() {
                policy.check_read_path(meta)?;
            }
        } else if source.host_page_cache() {
            exn::bail!(goose_io::IoError::access_denied(
                "Local file access is denied by session sandbox"
            ));
        }
        Ok(())
    }

    pub(super) fn check_view_sources_policy(
        &self,
        name: &str,
    ) -> exn::Result<(), goose_io::IoError> {
        if !self.sandbox.deny_local {
            return Ok(());
        }
        let policy = self.location_policy();
        for dep in self.relation_sources(name) {
            if let Some(src) = self.registered_source(&dep) {
                self.check_registered_source_policy(&dep, src.as_ref())?;
            } else if !is_information_schema_table(&dep)
                && !goose_io::is_remote_uri(&dep)
                && !dep.starts_with("goose_scan://")
                && self.runtime_mount_for_table(&dep).is_none()
            {
                policy.check_read_path(&dep)?;
            }
        }
        Ok(())
    }

    /// Lists every registered session setting with its current and default value. The
    /// registry ([`goose_sql::SESSION_SETTINGS`]) is the single source of names and meanings.
    pub fn session_settings(&self) -> Vec<SessionSettingRow> {
        let effective = self.sandbox_effective();
        let defaults = SessionSandbox::default();
        goose_sql::SESSION_SETTINGS
            .iter()
            .map(|descriptor| {
                let (value, default_value) = match descriptor.setting {
                    SessionSetting::MaxRecursionDepth => (
                        self.config.max_recursion_iterations.to_string(),
                        goose_exec::config::DEFAULT_MAX_RECURSION_ITERATIONS.to_string(),
                    ),
                    SessionSetting::Sandbox(setting) => (
                        self.sandbox.value(setting, effective),
                        defaults.value(setting, SandboxEffective::default()),
                    ),
                };
                SessionSettingRow {
                    name: descriptor.name,
                    value,
                    default_value,
                    locked: self.sandbox.locked,
                    description: descriptor.description,
                }
            })
            .collect()
    }

    /// The `system.settings` row of one setting, returned by `SET` and `RESET`.
    pub(super) fn setting_rows(&self, name: &str) -> Vec<Vec<ScalarValue>> {
        self.session_settings()
            .into_iter()
            .filter(|row| row.name == name)
            .map(SessionSettingRow::into_scalars)
            .collect()
    }

    /// Monotonically merges a connection-level `SessionSandbox` into this session and applies
    /// every active restriction (`read_only`, `deny_local`, memory/recursion caps).
    pub fn merge_sandbox(&mut self, incoming: SessionSandbox) {
        self.sandbox.merge(incoming);
        self.enforce_sandbox_state();
    }

    fn enforce_sandbox_state(&mut self) {
        if self.sandbox.read_only {
            self.read_only = true;
        }
        if self.sandbox.deny_local {
            self.location_policy.deny_local_access();
            if self.runtime.workspace_policy().is_some() {
                Arc::make_mut(&mut self.runtime).deny_local_access();
            }
            self.clear_adhoc_sources();
        }
        if let Some(mem) = self.sandbox.max_memory_bytes {
            self.clamp_memory_limit(usize::try_from(mem).unwrap_or(usize::MAX));
        }
        if let Some(depth) = self.sandbox.max_recursion_depth {
            self.clamp_max_recursion_depth(depth);
        }
        if self.sandbox.locked && self.config.max_recursion_iterations > 0 {
            self.sandbox.max_recursion_depth = self
                .sandbox
                .max_recursion_depth
                .into_iter()
                .chain(Some(self.config.max_recursion_iterations))
                .min();
            self.clamp_max_recursion_depth(self.config.max_recursion_iterations);
        }
    }

    pub(super) fn apply_sandbox_update(
        &mut self,
        update: SandboxUpdate,
    ) -> exn::Result<(), DataFrameError> {
        let effective = self.sandbox_effective();
        self.sandbox.apply(update, effective)?;
        self.enforce_sandbox_state();
        Ok(())
    }
}
