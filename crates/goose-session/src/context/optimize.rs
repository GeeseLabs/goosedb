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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_distributed::DistributedError;
use goose_distributed::cluster::next_distributed_job_id;
use goose_distributed::protocol::WireMessage;
use goose_distributed::transport::RpcAuthToken;
use goose_distributed::transport::send_rpc_with_auth;
use goose_distributed::transport::spawn_rpc;
use goose_exec::pool::MorselThreadPool;
use goose_exec::pool::QuantumStep;
use goose_io::credentials::StorageCredentials;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_lakehouse::iceberg::CatalogTableTarget;
use goose_lakehouse::iceberg::CompactionGroupOutcome;
use goose_lakehouse::iceberg::DataCompactionConfig;
use goose_lakehouse::iceberg::DataCompactionPlan;
use goose_lakehouse::iceberg::DataCompactionReport;
use goose_lakehouse::iceberg::compact::CompactionExecution;
use goose_lakehouse::iceberg::compact::CompactionRequest;
use goose_lakehouse::iceberg::compact::CompactionRun;
use goose_lakehouse::iceberg::compact::CompactionStrategy;
use goose_lakehouse::iceberg::decode_compaction_outcome_json;
use goose_sql::ContextOptions;
use goose_sql::ContextTarget;
use goose_sql::OptimizeKind;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::SqlOutput;
use crate::context::runtime::IcebergTargetMode;
use crate::context::runtime::ResolvedIcebergTarget;
use crate::context::runtime::context_rows;

#[derive(Clone, Debug)]
pub struct OptimizeOptions {
    pub data: bool,
    pub manifests: bool,
    pub expire_snapshots: bool,
    pub remove_orphans: bool,
    pub retain_last: usize,
    pub older_than_secs: Option<u64>,
    pub dry_run: bool,
    pub explicit_profile: Option<goose_io::EncoderProfile>,
    pub data_config: DataCompactionConfig,
}

impl Default for OptimizeOptions {
    fn default() -> Self {
        Self {
            data: true,
            manifests: false,
            expire_snapshots: false,
            remove_orphans: false,
            retain_last: 5,
            older_than_secs: None,
            dry_run: false,
            explicit_profile: None,
            data_config: DataCompactionConfig::default(),
        }
    }
}

impl OptimizeOptions {
    pub fn from_sql(mut options: ContextOptions) -> exn::Result<Self, DataFrameError> {
        let selected = [
            "data",
            "manifests",
            "expire_snapshots",
            "remove_orphans",
            "all",
        ]
        .iter()
        .any(|key| options.contains_key(*key));
        let all = read_bool(&mut options, "all", false)?;
        let data = read_bool(&mut options, "data", !selected || all)?;
        let manifests = read_bool(&mut options, "manifests", all)?;
        let expire_snapshots = read_bool(&mut options, "expire_snapshots", all)?;
        let remove_orphans = read_bool(&mut options, "remove_orphans", all)?;
        let dry_run = read_bool(&mut options, "dry_run", false)?;
        let force_rewrite_all = read_bool(&mut options, "force", false)?;
        let target_file_size_bytes = read_byte_size(&mut options, "target_file_size")?
            .unwrap_or(goose_lakehouse::iceberg::DEFAULT_COMPACT_TARGET_FILE_BYTES);
        let min_file_size_bytes = read_byte_size(&mut options, "min_file_size")?
            .unwrap_or_else(|| (target_file_size_bytes / 2).max(1));
        let profile = options
            .remove("profile")
            .map(|value| goose_io::parse_encoder_profile(&value))
            .transpose()
            .map_err(|e| DataFrameError::new(e.code, e.message))?;
        let defaults = DataCompactionConfig::default();
        let strategy = match options
            .remove("strategy")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("auto") => CompactionStrategy::Auto,
            Some("binpack") => CompactionStrategy::Binpack,
            Some("cluster") => CompactionStrategy::Cluster,
            Some("zorder") => CompactionStrategy::ZOrder,
            Some("hilbert") => CompactionStrategy::Hilbert,
            _ => exn::bail!(DataFrameError::invalid_sql("Unknown OPTIMIZE strategy")),
        };
        let batch_groups = read_u64(&mut options, "batch_groups")?
            .map(usize::try_from)
            .transpose()
            .map_err(|_| DataFrameError::invalid_sql("Invalid OPTIMIZE batch_groups"))?
            .unwrap_or(defaults.batch_groups);
        let max_batch_bytes =
            read_byte_size(&mut options, "max_batch_bytes")?.unwrap_or(defaults.max_batch_bytes);
        let max_group_bytes = read_byte_size(&mut options, "max_group_bytes")?;
        let max_file_size_bytes = read_byte_size(&mut options, "max_file_size")?;
        let columns = |value: String| {
            value
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(str::to_owned)
                .collect()
        };
        let sort_by = options.remove("sort_by").map_or_else(Vec::new, columns);
        let cluster_by = options.remove("cluster_by").map_or_else(Vec::new, columns);
        if !expire_snapshots && options.contains_key("retain_last") {
            exn::bail!(DataFrameError::invalid_sql(
                "OPTIMIZE RETAIN_LAST requires EXPIRE_SNAPSHOTS"
            ));
        }
        let retain_last = read_u64(&mut options, "retain_last")?
            .map(usize::try_from)
            .transpose()
            .map_err(|_| DataFrameError::invalid_sql("Invalid OPTIMIZE retain_last"))?
            .unwrap_or(5);
        let older_than_secs = read_duration_secs(&mut options, "older_than")?;
        if let Some((legacy, canonical)) = [
            ("target_file_size_mb", "target_file_size"),
            ("min_file_size_mb", "min_file_size"),
            ("older_than_secs", "older_than"),
        ]
        .into_iter()
        .find(|(k, _)| options.contains_key(*k))
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Unsupported OPTIMIZE option '{legacy}'; use '{canonical}'"
            )));
        }
        if let Some(unknown) = options.keys().next() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Unsupported OPTIMIZE option '{unknown}'"
            )));
        }
        Ok(Self {
            data,
            manifests,
            expire_snapshots,
            remove_orphans,
            retain_last,
            older_than_secs,
            dry_run,
            explicit_profile: profile,
            data_config: DataCompactionConfig {
                strategy,
                cluster_by,
                batch_groups,
                max_batch_bytes,
                max_group_bytes,
                max_file_size_bytes,
                target_file_size_bytes,
                min_file_size_bytes,
                force_rewrite_all,
                sort_by,
                encoder: goose_io::AdaptiveEncoderConfig::with_profile(profile.unwrap_or_default()),
                ..defaults
            },
        })
    }
}

fn read_bool(
    map: &mut ContextOptions,
    key: &str,
    default: bool,
) -> exn::Result<bool, DataFrameError> {
    Ok(
        match map
            .remove(key)
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None => default,
            Some("true" | "1" | "on") => true,
            Some("false" | "0" | "off") => false,
            _ => exn::bail!(DataFrameError::invalid_sql(format!(
                "OPTIMIZE option {key} requires a boolean"
            ))),
        },
    )
}

fn read_u64(map: &mut ContextOptions, key: &str) -> exn::Result<Option<u64>, DataFrameError> {
    map.remove(key)
        .map(|value| {
            value.parse().map_err(|_| {
                DataFrameError::invalid_sql(format!("OPTIMIZE option {key} requires an integer"))
                    .into()
            })
        })
        .transpose()
}

fn read_byte_size(map: &mut ContextOptions, key: &str) -> exn::Result<Option<u64>, DataFrameError> {
    map.remove(key)
        .map(|value| {
            let bytes = goose_ir::parse_byte_size(&value).map_err(|e| {
                DataFrameError::invalid_sql(format!("Invalid OPTIMIZE option {key}: {e}"))
            })?;
            if bytes == 0 {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "OPTIMIZE option {key} must be > 0"
                )));
            }
            Ok(bytes)
        })
        .transpose()
}

fn read_duration_secs(
    map: &mut ContextOptions,
    key: &str,
) -> exn::Result<Option<u64>, DataFrameError> {
    map.remove(key)
        .map(|value| {
            let spec = goose_ir::DurationSpec::parse_secs(&value).map_err(|e| {
                DataFrameError::invalid_sql(format!("Invalid OPTIMIZE option {key}: {e}"))
            })?;
            if !spec.is_whole_secs() {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "OPTIMIZE option {key} requires whole seconds (e.g. '7d', '24h', '30m', '0s')"
                )));
            }
            Ok(spec.as_secs())
        })
        .transpose()
}

#[derive(Clone, Debug)]
pub struct OptimizeLocation {
    pub location: String,
    pub format: SinkFormat,
    pub credentials: StorageCredentials,
    /// The catalog table whose commits publish the maintenance, if a catalog owns it.
    pub catalog: Option<CatalogTableTarget>,
}

impl SessionContext {
    pub fn resolve_optimize_location(
        &self,
        _kind: OptimizeKind,
        target: Option<&ContextTarget>,
    ) -> exn::Result<OptimizeLocation, DataFrameError> {
        let _context = self.enter_context();
        let io = DataFrameError::from_io;
        let location = match target {
            Some(ContextTarget::Location(location)) => location.clone(),
            Some(ContextTarget::Name(parts)) => {
                let name = parts.join(".");
                return self.resolve_named_optimize_target(&name)?.ok_or_else(|| {
                    DataFrameError::table_not_found(format!("Table '{name}' not found")).into()
                });
            }
            None => exn::bail!(DataFrameError::invalid_sql(
                "OPTIMIZE requires a table target"
            )),
        };
        self.validate_maintain_location(&location)?;
        if let Some(fmt) = non_iceberg_location_format(&location) {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Table '{location}' (format '{fmt}') does not support OPTIMIZE"
            )));
        }
        let credentials = self.credentials_for_location(&location).map_err(io)?;
        Ok(OptimizeLocation {
            credentials,
            location,
            format: SinkFormat::Iceberg,
            catalog: None,
        })
    }

    fn resolve_named_optimize_target(
        &self,
        name: &str,
    ) -> exn::Result<Option<OptimizeLocation>, DataFrameError> {
        Ok(self
            .resolve_iceberg_target(name, IcebergTargetMode::MaintainOptimize)?
            .map(
                |ResolvedIcebergTarget {
                     location,
                     credentials,
                     catalog,
                     ..
                 }| OptimizeLocation {
                    location,
                    format: SinkFormat::Iceberg,
                    credentials,
                    catalog,
                },
            ))
    }

    pub(crate) fn optimize_context(
        &mut self,
        kind: OptimizeKind,
        target: Option<ContextTarget>,
        options: ContextOptions,
        schema: Schema,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let cancel = self.execution.cancel_flag.as_deref();
        if maintenance_cancelled(cancel) {
            exn::bail!(DataFrameError::new(
                goose_ir::ErrorCode::Cancelled,
                "OPTIMIZE cancelled"
            ));
        }
        let mut options = OptimizeOptions::from_sql(options)?;
        options.data_config.write_origin = self.write_origin.clone();
        let target = self.resolve_optimize_location(kind, target.as_ref())?;
        let mut committed = false;
        let result = execute_optimize_target_with_cancel_for_host(
            &self.global,
            &target,
            &options,
            &[],
            None,
            self.config.num_drivers,
            self.tenant(),
            cancel,
            &mut committed,
        );
        if !options.dry_run && (committed || result.is_ok()) {
            let refresh = self.refresh_optimized_target(&target);
            self.clear_adhoc_sources();
            if result.is_ok() {
                refresh?;
            }
        }
        let counts = result?;
        self.clear_adhoc_sources();
        optimize_output(schema, &target.location, "iceberg", counts, options.dry_run)
    }

    /// Refreshes registered tables and lazy sources after publishing maintenance results.
    pub fn refresh_optimized_target(
        &mut self,
        target: &OptimizeLocation,
    ) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        if target.format == SinkFormat::Iceberg {
            // Compaction uses the table's own grant, which may be unavailable
            // to a session resolving credentials from the location alone.
            self.note_storage_commit(&target.location);
            self.invalidate_mounted_readers(&target.location);
            for name in self.sink_names_at(SinkFormat::Iceberg, &target.location) {
                self.refresh_iceberg_table(
                    &name,
                    &target.location,
                    target.credentials.clone(),
                    false,
                )?;
            }
        } else {
            self.storage_committed(&target.location);
        }
        self.table_stamps.retain(|_, stamp| {
            matches!(
                stamp.kind,
                crate::context::TableRegistrationKind::Iceberg {
                    pinned: Some(_),
                    ..
                }
            ) || !goose_lakehouse::same_storage_location(&stamp.location, &target.location)
        });
        self.catalog_changed();
        Ok(())
    }
}

#[derive(Debug, Default)]
pub struct MaintenanceCounts {
    pub files_before: u64,
    pub files_after: u64,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub workers_used: usize,
    pub committed: bool,
}

pub fn optimize_output(
    schema: Schema,
    location: &str,
    kind: &str,
    counts: MaintenanceCounts,
    dry_run: bool,
) -> exn::Result<SqlOutput, DataFrameError> {
    let number = |value| ScalarValue::Int64(i64::try_from(value).unwrap_or(i64::MAX));
    context_rows(
        schema,
        vec![vec![
            ScalarValue::Utf8(goose_io::redact_uri(location)),
            ScalarValue::Utf8(kind.into()),
            number(counts.files_before),
            number(counts.files_after),
            number(counts.bytes_before),
            number(counts.bytes_after),
            ScalarValue::Boolean(dry_run),
        ]],
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "explicit RPC auth threads alongside existing optimize execution inputs"
)]
pub fn execute_optimize_target_with_cancel(
    target: &OptimizeLocation,
    options: &OptimizeOptions,
    worker_addrs: &[String],
    rpc_auth: Option<&RpcAuthToken>,
    local_threads: usize,
    tenant: &goose_ir::TenantTag,
    cancel: Option<&AtomicBool>,
    committed: &mut bool,
) -> exn::Result<MaintenanceCounts, DataFrameError> {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    execute_optimize_target_with_cancel_for_host(
        &host,
        target,
        options,
        worker_addrs,
        rpc_auth,
        local_threads,
        tenant,
        cancel,
        committed,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "explicit host context and RPC auth thread alongside existing optimize execution inputs"
)]
pub(crate) fn execute_optimize_target_with_cancel_for_host(
    global: &goose_ir::GlobalContext,
    target: &OptimizeLocation,
    options: &OptimizeOptions,
    worker_addrs: &[String],
    rpc_auth: Option<&RpcAuthToken>,
    local_threads: usize,
    tenant: &goose_ir::TenantTag,
    cancel: Option<&AtomicBool>,
    committed: &mut bool,
) -> exn::Result<MaintenanceCounts, DataFrameError> {
    use goose_lakehouse::iceberg::*;
    let io = DataFrameError::from_io;
    if maintenance_cancelled(cancel) {
        exn::bail!(DataFrameError::new(
            goose_ir::ErrorCode::Cancelled,
            "OPTIMIZE cancelled"
        ));
    }
    let location = &target.location;
    let creds = &target.credentials;
    creds
        .location_policy()
        .check_maintain_path(location)
        .map_err(io)?;
    // Defense-in-depth: whenever the caller holds only MAINTAIN (not full WRITE) on the target
    // path or its CAS catalog pointer root, enforce logical rowset equivalence verification.
    let catalog_write_ok = match &target.catalog {
        Some(CatalogTableTarget::S3Cas(cas)) => creds
            .location_policy()
            .check_write_path(&goose_io::child_uri(&cas.warehouse, "_catalog"))
            .is_ok(),
        _ => true,
    };
    let enforced_options;
    let options = if (creds.location_policy().check_write_path(location).is_err()
        || !catalog_write_ok)
        && !options.data_config.verify_rowset_equivalence
    {
        enforced_options = {
            let mut copy = options.clone();
            copy.data_config.verify_rowset_equivalence = true;
            copy
        };
        &enforced_options
    } else {
        options
    };
    if target.format != SinkFormat::Iceberg {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "Format '{}' does not support OPTIMIZE",
            target.format.as_str()
        )));
    }
    if location.trim_end_matches('/').ends_with(".json") {
        exn::bail!(DataFrameError::invalid_sql(
            "OPTIMIZE requires an Iceberg table root"
        ));
    }
    let mut counts = MaintenanceCounts::default();
    let catalog = target.catalog.as_ref();
    // Every maintenance action runs as the writer that plans data compaction.
    let origin = &options.data_config.write_origin;
    let age = options
        .older_than_secs
        .map(|s| i64::try_from(s.saturating_mul(1000)).unwrap_or(i64::MAX));
    if options.remove_orphans {
        orphan_cutoff_ms(age, origin).map_err(io)?;
    }
    if options.data {
        if maintenance_cancelled(cancel) {
            return cancelled_maintenance(counts);
        }
        let plan = if let Some(table) = catalog {
            plan_data_compaction_catalog(location, table, &options.data_config, creds)
                .map_err(io)?
        } else {
            plan_data_compaction_location(location, &options.data_config, creds).map_err(io)?
        };
        if maintenance_cancelled(cancel) {
            return cancelled_maintenance(counts);
        }
        counts.files_before =
            (plan.total_data_files_before + plan.total_delete_files_before) as u64;
        counts.files_after = counts.files_before;
        counts.bytes_before = plan.total_data_bytes_before;
        counts.bytes_after = counts.bytes_before;
        if !options.dry_run && !plan.groups.is_empty() {
            let mut config = options.data_config.clone();
            config.encoder =
                goose_io::AdaptiveEncoderConfig::from_sink_options(&plan.write_options);
            if let Some(profile) = options.explicit_profile {
                config.encoder.profile = profile;
            }
            let (report, workers_used) = execute_data_compaction_with_cancel(
                plan,
                target,
                &config,
                CompactionWorkers {
                    global,
                    worker_addrs,
                    rpc_auth,
                    local_threads,
                    tenant,
                },
                cancel,
                committed,
            )
            .map_err(DataFrameError::from_distributed)?;
            counts.files_after = (report.data_files_after + report.delete_files_after) as u64;
            counts.bytes_after = report.bytes_after;
            counts.workers_used = workers_used;
            counts.committed |= report.committed;
            *committed |= counts.committed;
        }
    }
    if maintenance_cancelled(cancel) {
        return cancelled_maintenance(counts);
    }
    if options.manifests && !options.dry_run {
        let report = if let Some(table) = catalog {
            rewrite_manifests_catalog(
                location,
                table,
                DEFAULT_COMPACT_MANIFEST_BYTES,
                creds,
                origin,
            )
            .map_err(io)?
        } else {
            rewrite_manifests_location(location, DEFAULT_COMPACT_MANIFEST_BYTES, creds, origin)
                .map_err(io)?
        };
        counts.files_before += report.manifests_before as u64;
        counts.files_after += report.manifests_after as u64;
        counts.committed |= report.committed;
        *committed |= counts.committed;
    }
    let cutoff = options.older_than_secs.map(|seconds| {
        let epoch_ms = global
            .now_system_time()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        i64::try_from(epoch_ms.saturating_sub(u128::from(seconds) * 1000)).unwrap_or(i64::MAX)
    });
    if maintenance_cancelled(cancel) {
        return cancelled_maintenance(counts);
    }
    if options.expire_snapshots && !options.dry_run {
        let report = if let Some(table) = catalog {
            expire_snapshots_catalog(location, table, options.retain_last, cutoff, creds, origin)
                .map_err(io)?
        } else {
            expire_snapshots_location(location, options.retain_last, cutoff, creds, origin)
                .map_err(io)?
        };
        counts.files_before += report.files_deleted as u64;
        counts.bytes_before += report.bytes_freed;
        counts.committed |= report.snapshots_expired != 0;
        *committed |= counts.committed;
    }
    if maintenance_cancelled(cancel) {
        return cancelled_maintenance(counts);
    }
    if options.remove_orphans {
        let report = if let Some(table) = catalog {
            remove_orphan_files_catalog(location, table, age, options.dry_run, creds, origin)
                .map_err(io)?
        } else {
            remove_orphan_files_location(location, age, options.dry_run, creds, origin)
                .map_err(io)?
        };
        counts.files_before += report.orphan_files_found as u64;
        counts.files_after += report
            .orphan_files_found
            .saturating_sub(report.orphan_files_deleted) as u64;
        counts.bytes_before += report.bytes_reclaimed;
        counts.committed |= report.orphan_files_deleted != 0;
        *committed |= counts.committed;
    }
    Ok(counts)
}

fn non_iceberg_location_format(location: &str) -> Option<&'static str> {
    if goose_lakehouse::goose_db::is_goose_location(location) {
        return Some("goose");
    }
    let clean = location.split(['?', '#']).next().unwrap_or(location);
    let (_, ext) = clean.trim_end_matches('/').rsplit_once('.')?;
    match ext.to_ascii_lowercase().as_str() {
        "parquet" => Some("parquet"),
        "avro" => Some("avro"),
        "csv" => Some("csv"),
        "tsv" => Some("tsv"),
        "jsonl" | "ndjson" => Some("jsonl"),
        _ => None,
    }
}

fn maintenance_cancelled(cancel: Option<&AtomicBool>) -> bool {
    cancel.is_some_and(|flag| flag.load(Ordering::Acquire))
        || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
}

fn cancelled_maintenance(
    counts: MaintenanceCounts,
) -> exn::Result<MaintenanceCounts, DataFrameError> {
    if counts.committed {
        Ok(counts)
    } else {
        Err(DataFrameError::new(goose_ir::ErrorCode::Cancelled, "OPTIMIZE cancelled").into())
    }
}

struct RemoteCompactionCleanup<'a> {
    location: &'a str,
    snapshot: i64,
    run: String,
    credentials: &'a StorageCredentials,
    armed: bool,
}

impl Drop for RemoteCompactionCleanup<'_> {
    fn drop(&mut self) {
        if self.armed {
            goose_lakehouse::iceberg::cleanup_aborted_remote_compaction(
                self.location,
                self.snapshot,
                &self.run,
                self.credentials,
            );
        }
    }
}

struct WorkerJob<'a> {
    id: u64,
    workers: &'a [String],
    rpc_auth: Option<&'a RpcAuthToken>,
    done: bool,
}

impl Drop for WorkerJob<'_> {
    fn drop(&mut self) {
        for addr in self.workers {
            if !self.done {
                let _ = send_rpc_with_auth(
                    addr,
                    &WireMessage::CancelJob { job_id: self.id },
                    self.rpc_auth,
                );
            }
            let _ = send_rpc_with_auth(
                addr,
                &WireMessage::ClearJob { job_id: self.id },
                self.rpc_auth,
            );
        }
    }
}

struct CompactionWorkers<'a> {
    global: &'a goose_ir::GlobalContext,
    worker_addrs: &'a [String],
    rpc_auth: Option<&'a RpcAuthToken>,
    local_threads: usize,
    tenant: &'a goose_ir::TenantTag,
}

fn execute_data_compaction_with_cancel(
    mut plan: DataCompactionPlan,
    target: &OptimizeLocation,
    config: &DataCompactionConfig,
    workers: CompactionWorkers<'_>,
    cancel: Option<&AtomicBool>,
    committed: &mut bool,
) -> exn::Result<(DataCompactionReport, usize), DistributedError> {
    use goose_lakehouse::iceberg::*;
    let io = DistributedError::from_io;
    let CompactionWorkers {
        global,
        worker_addrs,
        rpc_auth,
        local_threads,
        tenant,
    } = workers;
    let credentials = &target.credentials;
    let groups = std::mem::take(&mut plan.groups);
    let mut batch = plan.clone();
    let remote_location = plan
        .table_location
        .as_deref()
        .filter(|location| goose_io::is_remote_uri(location));
    let remote = remote_location.is_some();
    let local = if remote {
        None
    } else {
        CompactionRun::start(&plan.table_dir, true).map_err(io)?
    };
    let job_id = next_distributed_job_id();
    let mut job = WorkerJob {
        id: job_id,
        workers: worker_addrs,
        rpc_auth,
        done: false,
    };
    let mut leases = Vec::new();
    for (idx, addr) in worker_addrs.iter().enumerate() {
        if maintenance_cancelled(cancel) {
            exn::bail!(DistributedError::cancelled("OPTIMIZE cancelled"));
        }
        let WireMessage::Pong { cpu_cores, .. } =
            send_rpc_with_auth(addr, &WireMessage::ping(), rpc_auth)?
        else {
            exn::bail!(DistributedError::transport("Compaction worker unavailable"));
        };
        let open = WireMessage::OpenJob {
            job_id,
            profile_shuffle: false,
            scan_credit: None,
            read_limits: Default::default(),
        };
        if !matches!(send_rpc_with_auth(addr, &open, rpc_auth)?, WireMessage::Ack) {
            exn::bail!(DistributedError::transport("Compaction job refused"));
        }
        for slot in 0..cpu_cores.clamp(1, 4) {
            leases.push((slot, idx));
        }
    }
    leases.sort_unstable();
    leases.truncate(groups.len());
    let pool = MorselThreadPool::current_or_for_host(global);
    let threads = local_threads.max(1);
    let active = threads.min(groups.len());
    let width = if leases.is_empty() {
        active
    } else {
        leases.len()
    };
    let wire_creds = if remote {
        credentials.to_wire_entries()
    } else {
        Vec::new()
    };
    let next = AtomicUsize::new(0);
    let stopped = Arc::new(AtomicBool::new(false));
    let produce = |worker_id: usize, tx: &mpsc::SyncSender<_>| {
        if stopped.load(Ordering::Acquire) || maintenance_cancelled(cancel) {
            return false;
        }
        let index = next.fetch_add(1, Ordering::Relaxed);
        let Some(group) = groups.get(index) else {
            return false;
        };
        // A distinct upload prefix per group also covers lost RPC replies.
        let run_id = local
            .as_ref()
            .map(|r| r.run_id().to_owned())
            .unwrap_or_else(goose_io::new_run_id);
        let cleanup = remote_location.map(|location| RemoteCompactionCleanup {
            location,
            snapshot: plan.base_snapshot_id,
            run: run_id.clone(),
            credentials,
            armed: true,
        });
        let task = CompactionGroupTask {
            table_dir: plan.table_dir.clone(),
            table_location: plan.table_location.clone(),
            base_metadata_location: plan.base_metadata_location.clone(),
            storage_credentials: wire_creds.clone(),
            base_snapshot_id: plan.base_snapshot_id,
            group_id: group.group_id,
            partition_spec_id: group.partition_spec_id,
            input_file_paths: group.input_file_paths.clone(),
            target_file_size_bytes: config.target_file_size_bytes,
            sort_by: plan.order.columns.clone(),
            encoder: config.encoder.clone(),
            staging_dir: local
                .as_ref()
                .map(|r| r.staging_dir().to_owned())
                .unwrap_or_else(|| remote_compaction_staging_dir(&run_id)),
            run_id,
            worker_id,
        };
        let request = CompactionRequest {
            task,
            strategy: plan.order.strategy,
            directions: plan.order.directions.clone(),
        };
        let outcome = if let Some(address) = worker_addrs.get(worker_id) {
            run_worker_task(address, job_id, &request, tenant, rpc_auth)
        } else {
            let scope = |count, f: &(dyn Fn(usize) + Sync)| pool.scope(count, &|i| f(i));
            let work = CompactionExecution::from(&request).parallel(threads / active, &scope);
            execute_compaction_group_location(work, credentials).map_err(io)
        };
        let ok = outcome.is_ok();
        tx.send((index, outcome, cleanup)).is_ok() && ok
    };
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel(width);
        let produce = &produce;
        if leases.is_empty() {
            // Keep the caller's live flag for in-group read checkpoints. For
            // borrowed flags the receiver relays cancellation through stopped.
            let mut budget = goose_vector::ScanByteBudget::current();
            if !matches!((cancel, budget.read_cancellation()), (Some(a), Some(b)) if std::ptr::eq(a, b))
            {
                budget = budget.with_cancellation(stopped.clone());
            }
            let pool = &pool;
            spawn_rpc(scope, move || {
                let _guard = budget.enter();
                pool.scope_quanta(active, &|_| (), &|idx, (), quantum| {
                    while produce(idx, &tx) {
                        if quantum.should_yield() {
                            return QuantumStep::Continue(());
                        }
                    }
                    QuantumStep::Done
                });
            });
        } else {
            for (_, worker) in leases {
                let sender = tx.clone();
                spawn_rpc(scope, move || while produce(worker, &sender) {});
            }
            drop(tx);
        }
        let mut run = || -> exn::Result<_, DistributedError> {
            let mut used = HashSet::new();
            let mut outcomes = Vec::new();
            let mut uncommitted = Vec::new();
            let mut bytes = 0u64;
            let mut remaining = groups.len();
            loop {
                if maintenance_cancelled(cancel) {
                    exn::bail!(DistributedError::cancelled("OPTIMIZE cancelled"));
                }
                let (idx, outcome, cleanup) = match rx.recv_timeout(Duration::from_millis(5)) {
                    Ok(result) => result,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(_) => exn::bail!(DistributedError::cancelled("Compaction interrupted")),
                };
                if maintenance_cancelled(cancel) {
                    exn::bail!(DistributedError::cancelled("OPTIMIZE cancelled"));
                }
                let outcome = outcome?;
                if !worker_addrs.is_empty() {
                    used.insert(outcome.worker_id);
                }
                if let Some(guard) = cleanup {
                    uncommitted.push((outcome.group_id, guard));
                }
                bytes = bytes.saturating_add(groups[idx].input_bytes);
                batch.groups.push(groups[idx].clone());
                outcomes.push(outcome);
                remaining -= 1;
                if remaining > 0
                    && (config.batch_groups == 0
                        || (outcomes.len() < config.batch_groups && bytes < config.max_batch_bytes))
                {
                    continue;
                }
                let completed = std::mem::take(&mut outcomes);
                if maintenance_cancelled(cancel) {
                    exn::bail!(DistributedError::cancelled("OPTIMIZE cancelled"));
                }
                let report = if let Some(table) = &target.catalog {
                    commit_data_compaction_catalog(&batch, table, completed, credentials)
                } else {
                    commit_data_compaction_location(&batch, completed, credentials)
                }
                .map_err(io)?;
                *committed |= report.committed;
                for (id, mut guard) in uncommitted.drain(..) {
                    guard.armed = report.conflicted_groups.contains(&id);
                    drop(guard);
                }
                if remaining == 0 {
                    return Ok((report, used.len()));
                }
                batch.groups.clear();
                bytes = 0;
            }
        };
        let result = run();
        stopped.store(true, Ordering::Release);
        drop(rx);
        job.done = result.is_ok();
        drop(job);
        result
    })
}

fn run_worker_task(
    address: &str,
    job_id: u64,
    task: &CompactionRequest,
    tenant: &goose_ir::TenantTag,
    rpc_auth: Option<&RpcAuthToken>,
) -> exn::Result<CompactionGroupOutcome, DistributedError> {
    let io = DistributedError::from_io;
    let task_json = task.encode().map_err(io)?;
    match send_rpc_with_auth(
        address,
        &WireMessage::RunCompactionTaskV2 {
            job_id,
            group_id: task.group_id as u64,
            task_json,
            deadline: goose_vector::QueryDeadline::current(),
            tenant: tenant.clone(),
        },
        rpc_auth,
    )? {
        WireMessage::CompactionTaskResult { outcome_json } => {
            let result = decode_compaction_outcome_json(&outcome_json).map_err(io)?;
            if result.group_id != task.group_id
                || result.worker_id != task.worker_id
                || result.staging_dir != task.staging_dir
            {
                exn::bail!(DistributedError::data_corruption(
                    "Compaction response does not match the dispatched task"
                ));
            }
            Ok(result)
        }
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            let mut err = DistributedError::new(code, message);
            if let Some(report) = report {
                err = err.with_report(*report);
            }
            exn::bail!(err);
        }
        _ => exn::bail!(DistributedError::transport(
            "Unexpected compaction response from worker"
        )),
    }
}
