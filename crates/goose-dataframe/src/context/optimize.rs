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

use goose_exec::DistributedError;
use goose_exec::distributed::cluster::next_distributed_job_id;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::transport::send_rpc;
use goose_exec::distributed::transport::spawn_rpc;
use goose_exec::pool::MorselThreadPool;
use goose_exec::pool::QuantumStep;
use goose_io::IcebergTableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::CatalogTableTarget;
use goose_io::iceberg::CompactionGroupOutcome;
use goose_io::iceberg::DataCompactionConfig;
use goose_io::iceberg::DataCompactionPlan;
use goose_io::iceberg::DataCompactionReport;
use goose_io::iceberg::compact::CompactionExecution;
use goose_io::iceberg::compact::CompactionRequest;
use goose_io::iceberg::compact::CompactionRun;
use goose_io::iceberg::compact::CompactionStrategy;
use goose_io::iceberg::decode_compaction_outcome_json;
use goose_io::iceberg::s3_cas_catalog::S3CasTableTarget;
use goose_io::mounts::MountKind;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::ContextOptions;
use goose_sql::ContextTarget;
use goose_sql::OptimizeKind;

use super::SessionContext;
use super::SqlOutput;
use super::runtime::context_rows;
use crate::DataFrameError;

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
            .unwrap_or(goose_io::iceberg::DEFAULT_COMPACT_TARGET_FILE_BYTES);
        let min_file_size_bytes = read_byte_size(&mut options, "min_file_size")?
            .unwrap_or_else(|| (target_file_size_bytes / 2).max(1));
        let profile = options
            .remove("profile")
            .map(|value| value.parse::<goose_io::EncoderProfile>())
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
                    DataFrameError::table_not_found("No Iceberg table matches OPTIMIZE target")
                        .into()
                });
            }
            None => exn::bail!(DataFrameError::invalid_sql(
                "OPTIMIZE requires an Iceberg table target"
            )),
        };
        self.validate_maintain_location(&location)?;
        if goose_io::goose_db::is_goose_location(&location) {
            exn::bail!(DataFrameError::invalid_sql(
                "Immutable .goose files do not require database compaction; use OPTIMIZE on an Iceberg table"
            ));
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
        let io = DataFrameError::from_io;
        if let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) {
            if mount.read_only {
                exn::bail!(DataFrameError::invalid_sql(
                    "Cannot optimize a read-only mount"
                ));
            }
            if mount.kind == MountKind::Iceberg {
                let credentials = self.mount_credentials(mount, &mount.source).map_err(io)?;
                let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                    &mount.source,
                    credentials.clone(),
                )
                .map_err(io)?;
                let id = super::runtime::directory_table_id(namespace, table);
                let Some(loaded) = catalog.load_table(&id.namespace, &id.name).map_err(io)? else {
                    return Ok(None);
                };
                self.check_owner(
                    name,
                    loaded
                        .metadata
                        .json()
                        .pointer("/properties/goose.managed_by")
                        .and_then(|o| o.as_str()),
                )
                .map_err(io)?;
                let location = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim_end_matches('/').to_owned())
                    .ok_or_else(|| {
                        DataFrameError::invalid_sql("Iceberg S3 table metadata missing location")
                    })?;
                self.validate_maintain_location(&location)?;
                return Ok(Some(OptimizeLocation {
                    location,
                    format: SinkFormat::Iceberg,
                    credentials,
                    catalog: Some(CatalogTableTarget::S3Cas(S3CasTableTarget {
                        warehouse: catalog.warehouse().to_owned(),
                        namespace: id.namespace,
                        name: id.name,
                    })),
                }));
            }
            if matches!(mount.kind, MountKind::IcebergRest) {
                self.catalog_mutation(name, mount, namespace, table, None)
                    .map_err(io)?;
                let rest = self.rest_table(mount, namespace, table).map_err(io)?;
                let Some(loaded) = rest.load().map_err(io)? else {
                    return Ok(None);
                };
                let location = loaded.metadata.location.trim_end_matches('/').to_owned();
                self.validate_maintain_location(&location)?;
                let credentials = self
                    .rest_credentials(mount, &location, loaded.credentials)
                    .map_err(io)?
                    .with_table_publisher(rest.clone());
                return Ok(Some(OptimizeLocation {
                    location,
                    format: SinkFormat::Iceberg,
                    credentials,
                    catalog: Some(CatalogTableTarget::Rest(Box::new(rest))),
                }));
            }
        }
        if self
            .registered_target(name)
            .is_some_and(|t| t.format == SinkFormat::Goose)
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Immutable .goose files do not require database compaction; use OPTIMIZE on an Iceberg table"
            ));
        }
        let source = if let Some(source) = self.registered_source(name) {
            source
        } else if let Some((mount, namespace, table)) = self.runtime_mount_for_table(name)
            && mount.kind == MountKind::Directory
        {
            let Some(resolved) = self
                .inspect_mount_table(&mount.alias, namespace, table, name)
                .map_err(io)?
            else {
                return Ok(None);
            };
            if resolved.source.as_any().is::<goose_io::GooseTableSource>() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Immutable .goose files do not require database compaction; use OPTIMIZE on an Iceberg table"
                ));
            }
            resolved.source
        } else if let Some(source) = self.resolve_adhoc_uri_source_checked(name).map_err(io)? {
            source
        } else {
            return Ok(None);
        };
        let Some(iceberg) = source.as_any().downcast_ref::<IcebergTableSource>() else {
            return Ok(None);
        };
        if self.catalog.contains_key(name) && !self.sink_targets.contains_key(name) {
            exn::bail!(DataFrameError::invalid_sql(
                "OPTIMIZE requires a writable Iceberg table root"
            ));
        }
        let location = iceberg.table_location().to_owned();
        self.validate_maintain_location(&location)?;
        let grants = StorageCredentials::from_wire_entries(source.storage_credentials_wire())
            .map_err(io)?
            .with_location_policy(self.location_policy().clone());
        Ok(Some(OptimizeLocation {
            location,
            format: SinkFormat::Iceberg,
            credentials: grants,
            catalog: None,
        }))
    }

    pub(crate) fn optimize_context(
        &mut self,
        kind: OptimizeKind,
        target: Option<ContextTarget>,
        options: ContextOptions,
        schema: Schema,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let mut options = OptimizeOptions::from_sql(options)?;
        options.data_config.write_origin = self.write_origin.clone();
        let target = self.resolve_optimize_location(kind, target.as_ref())?;
        let result = execute_optimize_target(&target, &options, &[], self.config.num_drivers);
        if !options.dry_run {
            let refresh = self.refresh_optimized_target(&target);
            self.clear_adhoc_sources();
            if result.is_ok() {
                refresh?;
            }
        }
        let counts = result?;
        let kind = if target.format == SinkFormat::Goose {
            "goose"
        } else {
            "iceberg"
        };
        self.clear_adhoc_sources();
        optimize_output(schema, &target.location, kind, counts, options.dry_run)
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

/// Runs maintenance with local compute threads or the supplied worker addresses.
pub fn execute_optimize_target(
    target: &OptimizeLocation,
    options: &OptimizeOptions,
    worker_addrs: &[String],
    local_threads: usize,
) -> exn::Result<MaintenanceCounts, DataFrameError> {
    execute_optimize_target_with_cancel(
        target,
        options,
        worker_addrs,
        local_threads,
        None,
        &mut false,
    )
}

pub fn execute_optimize_target_with_cancel(
    target: &OptimizeLocation,
    options: &OptimizeOptions,
    worker_addrs: &[String],
    local_threads: usize,
    cancel: Option<&AtomicBool>,
    committed: &mut bool,
) -> exn::Result<MaintenanceCounts, DataFrameError> {
    use goose_io::iceberg::*;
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
    if target.format == SinkFormat::Goose {
        exn::bail!(DataFrameError::invalid_sql(
            "Immutable .goose files do not require database compaction; use OPTIMIZE on an Iceberg table"
        ));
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
        let plan = if let Some(table) = catalog {
            plan_data_compaction_catalog(location, table, &options.data_config, creds)
                .map_err(io)?
        } else {
            plan_data_compaction_location(location, &options.data_config, creds).map_err(io)?
        };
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
                worker_addrs,
                local_threads,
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
        let epoch_ms = goose_ir::GlobalContext::current()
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
            goose_io::iceberg::cleanup_aborted_remote_compaction(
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
    done: bool,
}

impl Drop for WorkerJob<'_> {
    fn drop(&mut self) {
        for addr in self.workers {
            if !self.done {
                let _ = send_rpc(addr, &WireMessage::CancelJob { job_id: self.id });
            }
            let _ = send_rpc(addr, &WireMessage::ClearJob { job_id: self.id });
        }
    }
}

fn execute_data_compaction_with_cancel(
    mut plan: DataCompactionPlan,
    target: &OptimizeLocation,
    config: &DataCompactionConfig,
    worker_addrs: &[String],
    local_threads: usize,
    cancel: Option<&AtomicBool>,
    committed: &mut bool,
) -> exn::Result<(DataCompactionReport, usize), DistributedError> {
    use goose_io::iceberg::*;
    let io = DistributedError::from_io;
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
        done: false,
    };
    let mut leases = Vec::new();
    for (idx, addr) in worker_addrs.iter().enumerate() {
        let WireMessage::Pong { cpu_cores, .. } = send_rpc(addr, &WireMessage::ping())? else {
            exn::bail!(DistributedError::transport("Compaction worker unavailable"));
        };
        let open = WireMessage::OpenJob {
            job_id,
            profile_shuffle: false,
            scan_credit: None,
            read_limits: Default::default(),
        };
        if !matches!(send_rpc(addr, &open)?, WireMessage::Ack) {
            exn::bail!(DistributedError::transport("Compaction job refused"));
        }
        for slot in 0..cpu_cores.clamp(1, 4) {
            leases.push((slot, idx));
        }
    }
    leases.sort_unstable();
    leases.truncate(groups.len());
    let pool = MorselThreadPool::current_or_global();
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
            run_worker_task(address, job_id, &request)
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
            let budget = goose_vector::ScanByteBudget::current().with_cancellation(stopped.clone());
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
                let (idx, outcome, cleanup) = match rx.recv_timeout(Duration::from_millis(50)) {
                    Ok(result) => result,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(_) => exn::bail!(DistributedError::cancelled("Compaction interrupted")),
                };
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
                if maintenance_cancelled(cancel) {
                    exn::bail!(DistributedError::cancelled("OPTIMIZE cancelled"));
                }
                let completed = std::mem::take(&mut outcomes);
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
) -> exn::Result<CompactionGroupOutcome, DistributedError> {
    let io = DistributedError::from_io;
    let task_json = task.encode().map_err(io)?;
    match send_rpc(
        address,
        &WireMessage::RunCompactionTaskV2 {
            job_id,
            group_id: task.group_id as u64,
            task_json,
            deadline: goose_vector::QueryDeadline::current(),
            tenant: goose_ir::TenantTag::current(),
        },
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
