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

use goose_sql::SchemaProvider as _;

use super::*;
use crate::cluster::monotonic_now_ns;

impl ControlPlane {
    fn execute_context_statement_with_cancel(
        &self,
        statement: goose_sql::ContextStatement,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<(goose_dataframe::internal::SqlOutput, usize, bool), ControlError> {
        use goose_dataframe::context::optimize_output;

        let goose_sql::ContextStatement::Optimize {
            kind,
            ref target,
            ref options,
        } = statement
        else {
            let committed = matches!(statement, goose_sql::ContextStatement::RegisterTable { .. });
            let output = self
                .catalog
                .write_state()
                .session
                .execute_context_statement(statement)
                .map_err(ControlError::from_dataframe)?;
            self.invalidate_adhoc_epoch();
            return Ok((output, 0, committed));
        };
        let schema = goose_sql::context_statement_result_schema(&statement);
        let table_name = match target {
            Some(goose_sql::ContextTarget::Name(parts)) => Some(parts.join(".")),
            _ => None,
        };
        let (target, options) =
            Self::plan_optimize(&self.catalog.read_state(), kind, target.as_ref(), options)?;
        let counts = self.run_optimize(table_name.as_deref(), &target, &options, cancel)?;
        let workers_used = counts.workers_used;
        let committed = counts.committed;
        let kind = if target.format == SinkFormat::Goose {
            "goose"
        } else {
            "iceberg"
        };
        optimize_output(schema, &target.location, kind, counts, options.dry_run)
            .map(|output| (output, workers_used, committed))
            .map_err(ControlError::from_dataframe)
    }

    pub(super) fn plan_optimize(
        state: &catalog::CatalogState,
        kind: goose_sql::OptimizeKind,
        target: Option<&goose_sql::ContextTarget>,
        options: &goose_sql::ContextOptions,
    ) -> exn::Result<(goose_dataframe::context::OptimizeLocation, OptimizeOptions), ControlError>
    {
        if let Some(goose_sql::ContextTarget::Name(parts)) = target
            && let Some(record) = state.table_record(&parts.join("."))
        {
            validate_optimize_record(&record)?;
        }
        let target = state
            .session
            .resolve_optimize_location(kind, target)
            .map_err(ControlError::from_dataframe)?;
        let mut options =
            OptimizeOptions::from_sql(options.clone()).map_err(ControlError::from_dataframe)?;
        options.data_config.write_origin = state.session.write_origin().clone();
        Ok((target, options))
    }

    /// One automatic maintenance pass. Drain interrupts catalog reads as well
    /// as any compaction already dispatched to workers.
    pub async fn auto_compact_if_idle(&self) -> exn::Result<(), ControlError> {
        if self.is_draining() {
            exn::bail!(ControlError::cancelled("Coordinator draining"));
        }
        let control = self.clone();
        spawn_blocking(move || {
            let _context = control.global.enter();
            let _maintain = WorkloadClass::Maintain
                .scheduling_tenant(&control.tenant())
                .enter();
            let busy = || {
                control.is_draining()
                    || control.cluster.active_queries() > 0
                    || control.jobs.running_job_count() > 0
                    || control.jobs.queued_job_count() > 0
            };
            if busy()
                || control.jobs.options.read_only
                || control
                    .catalog_context()
                    .catalog
                    .read_session()
                    .is_read_only()
            {
                return;
            }
            let _budget = goose_vector::ScanByteBudget::current()
                .with_cancellation(control.draining.clone())
                .enter();
            for table in control.catalog_view().tables {
                if busy() {
                    break;
                }
                if !matches!(table.kind, TableKind::Iceberg | TableKind::IcebergRest)
                    || table.pinned_snapshot_id().is_some()
                {
                    continue;
                }
                let Ok(resolved) = control.resolve_catalog_table(&table.name) else {
                    continue;
                };
                if resolved.read_only
                    || resolved.mount_alias.as_deref().is_some_and(|alias| {
                        control
                            .operator_runtime()
                            .mounts()
                            .get(alias)
                            .is_some_and(|mount| mount.read_only)
                    })
                {
                    continue;
                }
                let Some(ice) = resolved.source.as_deref().and_then(|source| {
                    source
                        .as_any()
                        .downcast_ref::<goose_io::IcebergTableSource>()
                }) else {
                    continue;
                };
                let managed_by = ice
                    .property("goose.managed_by")
                    .map(str::trim)
                    .filter(|owner| !owner.is_empty())
                    .map(str::to_owned);
                if !iceberg_needs_auto_compaction(ice) || busy() {
                    continue;
                }
                let mut options = OptimizeOptions {
                    data: true,
                    manifests: false,
                    expire_snapshots: false,
                    remove_orphans: false,
                    ..OptimizeOptions::default()
                };
                options.data_config.verify_rowset_equivalence = true;
                if let Some(owner) = managed_by {
                    options.data_config.write_origin = goose_ir::WriteOriginWire::Managed(owner);
                }
                if let Err(error) = control.optimize_table(&table.name, &options)
                    && !control.is_draining()
                {
                    log::warn!("Auto-compact skipped for '{}': {error}", table.name);
                }
            }
        })
        .await
        .map_err(|error| ControlError::internal(format!("Auto-compaction failed: {error}")))?;
        if self.is_draining() {
            exn::bail!(ControlError::cancelled("Coordinator draining"));
        }
        Ok(())
    }

    /// Maintains a visible writable table using the same executor as SQL OPTIMIZE.
    pub fn optimize_table(
        &self,
        name: &str,
        options: &goose_dataframe::context::OptimizeOptions,
    ) -> exn::Result<goose_dataframe::context::MaintenanceCounts, ControlError> {
        if self.is_draining() {
            exn::bail!(ControlError::cancelled("Coordinator draining"));
        }
        if self.jobs.options.read_only {
            exn::bail!(ControlError::access_denied(
                "Server is running in read-only mode; maintenance operations are disabled"
            ));
        }
        let _budget = goose_vector::ScanByteBudget::current()
            .with_cancellation(self.draining.clone())
            .enter();
        let _tenant = self.enter_tenant();
        let _context = self.global.enter();
        let snapshot = self.catalog_context();
        if snapshot.catalog.read_session().is_read_only() {
            exn::bail!(ControlError::access_denied(
                "Session is read-only; maintenance operations are disabled"
            ));
        }
        let gate = &snapshot.catalog_update;
        // Hold only a shared catalog read guard while resolving table metadata and target
        // location, then release it before executing compaction so concurrent reads and DML
        // are never blocked by long-running maintenance I/O.
        let read_guard = loop {
            if self.is_draining() {
                exn::bail!(ControlError::cancelled("Coordinator draining"));
            }
            let poll = std::time::Duration::from_millis(10);
            if let Some(read) = gate.snapshot.try_read_for(poll) {
                break read;
            }
        };
        let _active = snapshot.cluster.begin_query_for(snapshot.tenant());
        let table = match snapshot.resolve_catalog_table(name) {
            Ok(table) => table,
            Err(err) if err.code == ErrorCode::TableNotFound => {
                let mut resolve_session = snapshot.catalog.read_session().fork();
                resolve_session.set_write_origin(options.data_config.write_origin.clone());
                let target = resolve_session
                    .resolve_optimize_location(
                        goose_sql::OptimizeKind::Table,
                        Some(&goose_sql::ContextTarget::Name(vec![name.to_owned()])),
                    )
                    .map_err(ControlError::from_dataframe)?;
                drop(read_guard);
                return snapshot.run_optimize(Some(name), &target, options, Some(&self.draining));
            }
            Err(err) => return Err(err),
        };
        if table.record.location.is_empty() {
            snapshot.authorize_table(
                TableAccess::Maintain,
                name,
                table.mount_alias.as_deref(),
                None,
            )?;
        } else {
            snapshot.check_maintain_output(
                &snapshot.catalog.read_session(),
                Some(name),
                &table.record.location,
            )?;
        }
        let mount_is_read_only = table.mount_alias.as_deref().is_some_and(|alias| {
            snapshot
                .operator_runtime()
                .mounts()
                .get(alias)
                .is_some_and(|mount| mount.read_only)
                || snapshot
                    .catalog
                    .read_session()
                    .runtime_context()
                    .mounts()
                    .resolve(alias)
                    .is_some_and(|mount| mount.read_only)
        });
        if mount_is_read_only {
            exn::bail!(ControlError::new(
                ErrorCode::AccessDenied,
                "Cannot optimize a read-only mount"
            ));
        }
        if table.record.kind == TableKind::View {
            exn::bail!(ControlError::invalid_sql(format!(
                "View '{name}' does not support OPTIMIZE"
            )));
        }
        if !matches!(
            table.record.kind,
            TableKind::Iceberg | TableKind::IcebergRest
        ) {
            let fmt = table
                .source
                .as_deref()
                .map(goose_io::source_format_name)
                .filter(|&fmt| fmt != "external")
                .unwrap_or_else(|| match table.record.kind {
                    TableKind::Temp | TableKind::Memory => "memory",
                    other => other.as_str(),
                });
            exn::bail!(ControlError::invalid_sql(format!(
                "Table '{name}' (format '{fmt}') does not support OPTIMIZE"
            )));
        }
        if table.read_only {
            exn::bail!(ControlError::invalid_sql(
                "OPTIMIZE requires a writable Iceberg table root"
            ));
        }
        validate_optimize_record(&table.record)?;
        if table.record.kind == TableKind::IcebergRest || table.record.namespace.is_some() {
            let mut resolve_session = snapshot.catalog.read_session().fork();
            resolve_session.set_write_origin(options.data_config.write_origin.clone());
            let target = resolve_session
                .resolve_optimize_location(
                    goose_sql::OptimizeKind::Table,
                    Some(&goose_sql::ContextTarget::Name(vec![name.to_owned()])),
                )
                .map_err(ControlError::from_dataframe)?;
            drop(read_guard);
            return snapshot.run_optimize(Some(name), &target, options, Some(&self.draining));
        }
        let target = goose_dataframe::context::OptimizeLocation {
            format: SinkFormat::Iceberg,
            credentials: table
                .record
                .storage_credentials()
                .with_location_policy(snapshot.catalog.location_policy()),
            location: table.record.location,
            catalog: None,
        };
        drop(read_guard);
        snapshot.run_optimize(Some(name), &target, options, Some(&self.draining))
    }

    fn run_optimize(
        &self,
        table_name: Option<&str>,
        target: &goose_dataframe::context::OptimizeLocation,
        options: &goose_dataframe::context::OptimizeOptions,
        cancel: Option<&std::sync::atomic::AtomicBool>,
    ) -> exn::Result<goose_dataframe::context::MaintenanceCounts, ControlError> {
        if self.jobs.options.read_only {
            exn::bail!(ControlError::access_denied(
                "Server is running in read-only mode; maintenance operations are disabled"
            ));
        }
        let session = self.catalog.read_session();
        if session.is_read_only() {
            exn::bail!(ControlError::access_denied(
                "Session is read-only; maintenance operations are disabled"
            ));
        }
        self.check_maintain_output(&session, table_name, &target.location)?;
        self.check_location(&session, &target.location, TableAccess::Maintain)?;
        self.validate_durable_output(&target.location)?;
        // Whenever the caller holds MAINTAIN without full WRITE privilege (via scope, catalog
        // RBAC role, or storage location grant), mandatorily enable logical rowset equivalence
        // verification before committing replacement snapshots.
        let default_db_write_ok = if table_name.is_none() {
            let runtime = session.runtime_context();
            match runtime
                .database()
                .and_then(|db| runtime.mounts().resolve(db))
            {
                Some(mount) => self
                    .check_resource(
                        &session,
                        &mount.alias,
                        Some(&mount.alias),
                        &mount.source,
                        TableAccess::Write,
                    )
                    .is_ok(),
                None => true,
            }
        } else {
            true
        };
        let catalog_write_ok = match &target.catalog {
            Some(goose_io::iceberg::CatalogTableTarget::S3Cas(cas)) => target
                .credentials
                .location_policy()
                .check_write_path(&goose_io::child_uri(&cas.warehouse, "_catalog"))
                .is_ok(),
            _ => true,
        };
        let has_full_write = self.principal.scopes.contains("query:write")
            && default_db_write_ok
            && catalog_write_ok
            && self
                .check_output(&session, table_name, &target.location)
                .is_ok()
            && self
                .check_location(&session, &target.location, TableAccess::Write)
                .is_ok()
            && target
                .credentials
                .location_policy()
                .check_write_path(&target.location)
                .is_ok();
        drop(session);
        let enforced_options;
        let options = if !has_full_write && !options.data_config.verify_rowset_equivalence {
            enforced_options = {
                let mut copy = options.clone();
                copy.data_config.verify_rowset_equivalence = true;
                copy
            };
            &enforced_options
        } else {
            options
        };
        let tenant = WorkloadClass::Maintain.scheduling_tenant(&self.tenant());
        let _maintain_scope = tenant.enter();
        let uses_workers = options.data
            && target.format != SinkFormat::Goose
            && !catalog::is_relative_local_sink(&target.location);
        let lease = uses_workers.then(|| self.cluster.lease_warm_workers());
        let workers = lease
            .as_ref()
            .map(|lease| lease.addrs())
            .unwrap_or_default();
        let threads = self.catalog.execution_config().num_drivers;
        let auth = self.cluster.rpc_auth();
        let _auth = goose_exec::distributed::transport::RpcAuthScope::enter(auth.as_ref());
        let execute = |workers: &[String], committed: &mut bool| {
            goose_dataframe::context::optimize::execute_optimize_target_with_cancel(
                target, options, workers, threads, &tenant, cancel, committed,
            )
            .map_err(ControlError::from_dataframe)
        };
        let mut committed = false;
        let result = execute(&workers, &mut committed);
        drop(lease);
        let cancelled =
            || cancel.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire));
        let result = if !committed
            && !cancelled()
            && result
                .as_ref()
                .is_err_and(|error| error.code == ErrorCode::Transport)
            && self.cluster.evict_unreachable_workers(&workers) > 0
        {
            let lease = self.cluster.lease_warm_workers();
            execute(&lease.addrs(), &mut committed)
        } else {
            result
        };
        if !options.dry_run && (committed || !cancelled()) {
            let _publish = self.catalog_update.write();
            self.publish_storage_changes(committed.then(|| target.location.clone()));
            let refreshed = self.catalog.refresh_optimized_target(target);
            drop(_publish);
            match (&result, refreshed) {
                (Ok(counts), Err(error)) if counts.committed => {
                    log::warn!("OPTIMIZE committed but catalog refresh failed: {error}");
                }
                (Ok(_), Err(error)) => return Err(error),
                _ => {}
            }
        }
        result
    }

    pub(super) fn validate_purge(
        &self,
        state: &catalog::CatalogState,
        statement: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        if let SqlStatement::DropTable {
            name, purge: true, ..
        } = statement
            && let Some(record) = state.table_record(name)
            && state.session.owns_storage_directory(&record.name)
            && self
                .warehouse_location
                .iter()
                .map(String::as_str)
                .chain(self.warehouse_dir.iter().filter_map(|path| path.to_str()))
                .any(|root| goose_io::same_storage_location(root, &record.location))
        {
            exn::bail!(ControlError::invalid_sql(
                "Refusing to purge the warehouse root"
            ));
        }
        Ok(())
    }

    pub(super) fn execute_direct_statement(
        &self,
        query_id: &str,
        stmt: SqlStatement,
        max_rows: Option<usize>,
        started_ns: u64,
        cancel: Option<&Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let session = self.catalog.read_session();
        self.validate_statement_output(&session, &stmt)?;
        let referenced_tables = match &stmt {
            SqlStatement::DescribeTable { table_name } => session.relation_sources(table_name),
            SqlStatement::CloneTable { source, .. } => session.relation_sources(source),
            SqlStatement::Delete { plan, .. }
            | SqlStatement::Update { plan, .. }
            | SqlStatement::Merge { plan, .. } => plan.referenced_tables(),
            SqlStatement::Context(command) => match command.as_ref() {
                goose_sql::ContextStatement::Optimize {
                    target: Some(goose_sql::ContextTarget::Name(parts)),
                    ..
                } => session.relation_sources(&parts.join(".")),
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        drop(session);
        let mut sink_summary = None;
        let (schema, batches, label, workers_used, committed) = match stmt {
            SqlStatement::Context(statement) => {
                let (output, workers_used, committed) = self
                    .execute_context_statement_with_cancel(*statement, cancel.map(Arc::as_ref))?;
                let goose_dataframe::internal::SqlOutput::Rows {
                    schema, batches, ..
                } = output
                else {
                    unreachable!("Context statements return rows");
                };
                (schema, batches, "Session context", workers_used, committed)
            }
            dml @ (SqlStatement::Delete { .. }
            | SqlStatement::Update { .. }
            | SqlStatement::Merge { .. }) => {
                let (kind, label, table, file_col, pos_col, row_id_col, plan, explain) = match dml {
                    SqlStatement::Delete {
                        table,
                        file_col,
                        pos_col,
                        plan,
                        explain,
                    } => (
                        goose_dataframe::context::DmlKind::Delete,
                        "Delete",
                        table,
                        file_col,
                        pos_col,
                        None,
                        plan,
                        explain,
                    ),
                    SqlStatement::Update {
                        table,
                        file_col,
                        pos_col,
                        row_id_col,
                        plan,
                        explain,
                    } => (
                        goose_dataframe::context::DmlKind::Update,
                        "Update",
                        table,
                        file_col,
                        pos_col,
                        Some(row_id_col),
                        plan,
                        explain,
                    ),
                    SqlStatement::Merge {
                        table,
                        file_col,
                        pos_col,
                        row_id_col,
                        plan,
                        explain,
                        ..
                    } => (
                        goose_dataframe::context::DmlKind::Merge,
                        "Merge",
                        table,
                        file_col,
                        pos_col,
                        Some(row_id_col),
                        plan,
                        explain,
                    ),
                    _ => unreachable!("matched Delete, Update, or Merge"),
                };
                let mut forked = self
                    .catalog
                    .read_session()
                    .fork_for_direct_execution(cancel.cloned());
                let outcome = forked
                    .execute_dml_outcome(goose_dataframe::context::DmlExecutionRequest {
                        kind,
                        table: table.clone(),
                        file_col,
                        pos_col,
                        row_id_col,
                        plan,
                        explain,
                    })
                    .map_err(|err| self.adapt_stateless_error(ControlError::from_dataframe(err)))?;
                match outcome.output {
                    goose_dataframe::internal::SqlOutput::Explain(explain_text) => {
                        let wall_ms =
                            (monotonic_now_ns().saturating_sub(started_ns) as f64) / 1_000_000.0;
                        return Ok(QueryExecutionResponse {
                            logical_plan: explain_text.clone(),
                            optimized_plan: explain_text.clone(),
                            physical_plan: explain_text.clone(),
                            referenced_tables: Some(referenced_tables),
                            explain_text: Some(explain_text),
                            ..QueryExecutionResponse::empty(
                                query_id,
                                RoutingMode::LocalScaleUp,
                                wall_ms,
                            )
                        });
                    }
                    goose_dataframe::internal::SqlOutput::Rows {
                        schema, batches, ..
                    } => {
                        let committed = outcome.committed;
                        if committed {
                            // Keep the status batch's row count separate from affected rows.
                            sink_summary = Some(goose_io::SinkCommitSummary {
                                target_path: goose_io::redact_uri(&outcome.target.location).into(),
                                format: SinkFormat::Iceberg,
                                write_mode: goose_ir::SinkWriteMode::Overwrite,
                                rows_written: outcome.affected_rows,
                                files_written: 0,
                                bytes_written: 0,
                                output_files: Vec::new(),
                                snapshot_id: None,
                                format_version: None,
                                encode_reports: Vec::new(),
                            });
                            let opt_target = outcome.target.as_optimize_location();
                            let epoch_before = self.catalog.read_state().memory_epoch;
                            let (staged, staged_names, staged_refreshes) =
                                self.stage_location_refreshes(&opt_target.location, label);
                            let _publish = self.catalog_update.write();
                            let race = self.catalog.read_state().memory_epoch != epoch_before
                                || staged_refreshes.iter().any(
                                    |(expected_loc, expected_rev, fresh)| {
                                        self.catalog.get_table(&fresh.name).is_none_or(|cur| {
                                            !goose_io::same_storage_location(
                                                &cur.location,
                                                expected_loc,
                                            ) || cur.fingerprint_revision() != *expected_rev
                                        })
                                    },
                                )
                                || staged_names.iter().any(|name| {
                                    self.catalog.get_table(name).is_none_or(|cur| {
                                        !goose_io::same_storage_location(
                                            &cur.location,
                                            &opt_target.location,
                                        )
                                    })
                                });
                            if race {
                                // Another commit or catalog refresh updated registrations while
                                // we staged lock-free. Re-read storage under the catalog write
                                // gate so both `session.catalog` and `registrations` advance
                                // strictly monotonically to the latest committed snapshot.
                                let (fresh_staged, _, fresh_refreshes) =
                                    self.stage_location_refreshes(&opt_target.location, label);
                                let to_install: Vec<TableRecord> = fresh_refreshes
                                    .into_iter()
                                    .map(|(_, _, fresh)| fresh)
                                    .collect();
                                if !to_install.is_empty() {
                                    self.catalog
                                        .install_refreshed_sources(&fresh_staged, to_install);
                                }
                            } else {
                                let to_install: Vec<TableRecord> = staged_refreshes
                                    .into_iter()
                                    .map(|(_, _, fresh)| fresh)
                                    .collect();
                                if !to_install.is_empty() {
                                    self.catalog.install_refreshed_sources(&staged, to_install);
                                }
                            }
                            let mut state = self.catalog.write_state();
                            state.memory_epoch = state.memory_epoch.wrapping_add(1);
                            let has_sink_target_at_location =
                                state.session.catalog().keys().any(|name| {
                                    state.session.sink_target(name).is_some_and(|t| {
                                        t.format == SinkFormat::Iceberg
                                            && goose_io::same_storage_location(
                                                &t.path,
                                                &opt_target.location,
                                            )
                                    })
                                });
                            // Every unpinned sink-backed Iceberg table at `opt_target.location`
                            // has already been refreshed into both `session.catalog` and
                            // `state.registrations` by `install_refreshed_sources` above (which
                            // also invalidates mounted readers). Skip `refresh_optimized_target`
                            // when sink targets exist so we neither reopen S3 under
                            // `catalog_update.write()` nor desynchronize `registrations`.
                            let refreshed = if has_sink_target_at_location {
                                Ok(())
                            } else {
                                state.session.refresh_optimized_target(&opt_target)
                            };
                            state.session.clear_adhoc_sources();
                            drop(state);
                            self.publish_storage_changes(Some(outcome.target.location));
                            drop(_publish);
                            if let Err(error) = refreshed {
                                log::warn!("{label} committed but catalog refresh failed: {error}");
                            }
                        }
                        (schema, batches, label, 0, committed)
                    }
                }
            }
            direct => {
                let mut state = self.catalog.write_state();
                let changed = match &direct {
                    SqlStatement::DropTable { name, .. }
                    | SqlStatement::CreateTable { name, .. }
                    | SqlStatement::CloneTable { name, .. }
                    | SqlStatement::AlterTable { name, .. }
                    | SqlStatement::RenameTable { name, .. } => Some(name.clone()),
                    SqlStatement::DropSchema { name, .. } => Some(name.join(".")),
                    _ => None,
                };
                let (label, mutates_catalog) = match &direct {
                    SqlStatement::CreateTable { .. } => ("CreateTable", true),
                    SqlStatement::CloneTable { .. } => ("CloneTable", true),
                    SqlStatement::DropTable { .. } => ("DropTable", true),
                    SqlStatement::CreateSchema { .. } => ("CreateSchema", true),
                    SqlStatement::DropSchema { .. } => ("DropSchema", true),
                    SqlStatement::AlterTable { .. } => ("AlterTable", true),
                    SqlStatement::RenameTable { .. } => ("RenameTable", true),
                    SqlStatement::CreateView { .. } => ("CreateView", true),
                    SqlStatement::DropView { .. } => ("DropView", true),
                    SqlStatement::DescribeTable { .. } => ("DescribeTable", false),
                    _ => ("NoOp", false),
                };
                self.validate_purge(&state, &direct)?;
                let (output, paths) = state.session.track_storage_commits(|session| {
                    session.execute_direct_ddl_or_metadata(direct, |_| None)
                });
                if output.is_ok() {
                    if let Some(name) = changed.as_ref() {
                        // Registration stamps belong to the previous source.
                        state.registrations.remove(name);
                    }
                    if mutates_catalog {
                        state.memory_epoch = state.memory_epoch.wrapping_add(1);
                    }
                }
                drop(state);
                if changed.is_some() {
                    self.publish_storage_changes(paths);
                }
                let output = output
                    .map_err(|err| self.adapt_stateless_error(ControlError::from_dataframe(err)))?;
                let goose_dataframe::internal::SqlOutput::Rows {
                    schema, batches, ..
                } = output
                else {
                    unreachable!("Direct DDL and metadata return rows");
                };
                (schema, batches, label, 0, mutates_catalog)
            }
        };
        let mut response = self.finish_direct_response(
            query_id,
            started_ns,
            max_rows,
            schema,
            batches,
            label.into(),
        )?;
        response.referenced_tables = Some(referenced_tables);
        response.committed = committed;
        response.sink_summary = sink_summary;
        if workers_used != 0 {
            response.routing_mode = RoutingMode::DistributedCluster;
        }
        Ok(response)
    }

    fn stage_location_refreshes(
        &self,
        location: &str,
        label: &str,
    ) -> (
        ControlCatalog,
        Vec<String>,
        Vec<(String, String, TableRecord)>,
    ) {
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let matching_names: Vec<String> = {
            let state = self.catalog.read_state();
            let mut names = std::collections::BTreeSet::new();
            for (name, stamp) in &state.registrations {
                if goose_io::same_storage_location(&stamp.location, location) {
                    names.insert(name.clone());
                }
            }
            for name in state.session.catalog().keys() {
                if state
                    .table_record(name)
                    .is_some_and(|rec| goose_io::same_storage_location(&rec.location, location))
                {
                    names.insert(name.clone());
                }
            }
            names.into_iter().collect()
        };
        let unpinned: Vec<TableRecord> = matching_names
            .iter()
            .filter_map(|name| self.catalog.get_table(name))
            .filter(|record| record.pinned_snapshot_id().is_none())
            .collect();
        let unpinned_names: Vec<String> = unpinned.iter().map(|r| r.name.clone()).collect();
        let mut refreshed = Vec::new();
        for record in &unpinned {
            match staged.refresh_source(record, None) {
                Ok(Some(fresh)) => {
                    refreshed.push((
                        record.location.clone(),
                        record.fingerprint_revision(),
                        fresh,
                    ));
                }
                Ok(None) => {}
                Err(error) => {
                    log::warn!(
                        "{label} committed but registration refresh failed for '{}': {error}",
                        record.name
                    );
                }
            }
        }
        (staged, unpinned_names, refreshed)
    }

    pub(crate) fn finish_direct_response(
        &self,
        query_id: &str,
        started_ns: u64,
        max_rows: Option<usize>,
        out_schema: Schema,
        batches: Vec<RowVector>,
        plan_label: String,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let wall_ms = (monotonic_now_ns().saturating_sub(started_ns) as f64) / 1_000_000.0;
        let (columns, rows, total_rows, truncated) =
            crate::execution::summarize_batches(&out_schema, &batches, max_rows);
        Ok(QueryExecutionResponse {
            schema: out_schema,
            batches,
            columns,
            rows,
            total_rows,
            truncated,
            logical_plan: plan_label.clone(),
            optimized_plan: plan_label.clone(),
            physical_plan: plan_label,
            ..QueryExecutionResponse::empty(query_id, RoutingMode::LocalScaleUp, wall_ms)
        })
    }
}

fn validate_optimize_record(record: &TableRecord) -> exn::Result<(), ControlError> {
    if record.kind == TableKind::Iceberg
        && (record.pinned_snapshot_id().is_some()
            || (record.namespace.is_none()
                && record.location.trim_end_matches('/').ends_with(".json")))
    {
        exn::bail!(ControlError::invalid_sql(
            "OPTIMIZE requires an Iceberg table root"
        ));
    }
    Ok(())
}

fn iceberg_needs_auto_compaction(ice: &goose_io::IcebergTableSource) -> bool {
    const SMALL_FILE_BYTES: u64 = 16 * 1024 * 1024;
    let Ok(delete_files) = ice.try_delete_file_count() else {
        return false;
    };
    if delete_files > 0 {
        return true;
    }
    let Ok(data_files) = ice.try_data_files() else {
        return false;
    };
    let mut small_files = 0usize;
    let mut total_rows = 0u64;
    let mut total_row_groups = 0usize;
    for df in &data_files {
        let size_bytes = df.file_size_in_bytes.max(0) as u64;
        if size_bytes < SMALL_FILE_BYTES {
            small_files += 1;
        }
        total_rows += df.record_count.max(0) as u64;
        let Ok(rgs) = ice.data_file_row_group_count(df) else {
            return false;
        };
        total_row_groups += rgs;
    }
    let avg_row_group_rows = total_rows.checked_div(total_row_groups as u64).unwrap_or(0);
    small_files >= 2 || (total_row_groups > 4 && avg_row_group_rows < 65_536)
}
