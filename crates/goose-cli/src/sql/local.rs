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

//! Local embedded SQL session wrapper with interruptible execution and catalog caching.

use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_dataframe::Database;
use goose_dataframe::Session;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use parking_lot::Mutex;

use crate::client;
use crate::error::CliError;
use crate::output::QueryOutput;
use crate::repl;
use crate::sql::spawn_blocking_in_context;
use crate::workspace;

const CATALOG_CACHE_TTL_NS: u64 = 30_000_000_000;

const READ_ONLY_SQL_VERBS: &[&str] = &[
    "SELECT",
    "FROM",
    "WITH",
    "VALUES",
    "PIVOT",
    "UNPIVOT",
    "SHOW",
    "DESCRIBE",
    "DESC",
    "EXPLAIN",
    "SUMMARIZE",
];

pub(crate) fn is_read_only_sql_verb(word: &str) -> bool {
    READ_ONLY_SQL_VERBS
        .iter()
        .any(|verb| word.eq_ignore_ascii_case(verb))
}

pub struct LocalSql {
    pub(crate) ctx: Arc<goose_ir::GlobalContext>,
    posture: WorkspacePosture,
    write_origin: Option<crate::cli::WriteOriginArg>,
    pub session: Session,
    pub baseline: WorkspaceSpec,
    layers: Mutex<workspace::SessionSettings>,
    pub catalog: Mutex<Option<(u64, repl::CatalogSnapshot)>>,
}

impl LocalSql {
    pub fn new(
        ctx: &Arc<goose_ir::GlobalContext>,
        db: &Arc<Database>,
    ) -> exn::Result<Arc<Self>, CliError> {
        Self::new_with_posture(ctx, db, WorkspacePosture::TrustedHost)
    }

    pub(crate) fn new_with_posture(
        ctx: &Arc<goose_ir::GlobalContext>,
        db: &Arc<Database>,
        posture: WorkspacePosture,
    ) -> exn::Result<Arc<Self>, CliError> {
        Self::new_with_posture_timeout_and_origin(ctx, db, posture, None, None)
    }

    pub(crate) fn new_with_posture_timeout_and_origin(
        ctx: &Arc<goose_ir::GlobalContext>,
        db: &Arc<Database>,
        posture: WorkspacePosture,
        timeout: Option<Duration>,
        write_origin: Option<crate::cli::WriteOriginArg>,
    ) -> exn::Result<Arc<Self>, CliError> {
        let mut opts = goose_dataframe::SessionOptions::default();
        opts.timeout = timeout;
        let session = db.session(opts).map_err(CliError::from_dataframe)?;
        if let Some(ref origin) = write_origin {
            session.set_write_origin(origin.to_wire());
        }
        Ok(Arc::new(Self {
            ctx: Arc::clone(ctx),
            posture,
            write_origin,
            layers: Mutex::new(workspace::SessionSettings {
                baseline: session.workspace().defaults,
                ..Default::default()
            }),
            baseline: session.workspace(),
            session,
            catalog: Mutex::new(None),
        }))
    }

    pub(crate) async fn remote_async(
        &self,
        sql: &str,
    ) -> exn::Result<Option<(client::Remote, String)>, CliError> {
        let Some(route) = self
            .session
            .remote_route(sql)
            .map_err(CliError::from_dataframe)?
        else {
            return Ok(None);
        };
        let (prepared_sql, wire_workspace) = self
            .session
            .prepare_remote_sql(sql, &route)
            .map_err(CliError::from_dataframe)?;
        let spec = self.session.workspace();
        let remote = client::Remote::from_workspace_route(
            &self.ctx,
            &route.endpoint,
            route.auth.as_deref(),
            &spec,
            &self.posture,
        )
        .await?
        .with_job_options(client::JobOptions {
            write_origin: self.write_origin.clone(),
            idempotency_key: None,
        })
        .with_workspace(wire_workspace)?;
        Ok(Some((remote, prepared_sql)))
    }

    pub(crate) fn remote(
        &self,
        sql: &str,
    ) -> exn::Result<Option<(client::Remote, String)>, CliError> {
        tokio::runtime::Handle::current().block_on(self.remote_async(sql))
    }

    pub fn execute(
        &self,
        sql: &str,
        explain: bool,
        interrupted: &AtomicBool,
    ) -> exn::Result<QueryOutput, CliError> {
        let _query = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Query);
        let check_interrupt = || -> exn::Result<(), CliError> {
            if interrupted.load(Ordering::Acquire) {
                exn::bail!(CliError::interrupted());
            }
            Ok(())
        };
        check_interrupt()?;
        let first_word = repl::first_sql_word(sql).unwrap_or_default();
        let plans = if explain && !first_word.eq_ignore_ascii_case("explain") {
            match self.session.query(&format!("EXPLAIN VERBOSE {sql}"), &[]) {
                Ok(plan) => plan
                    .explain_text()
                    .unwrap_or("Direct SQL statement")
                    .to_owned(),
                Err(error) if error.code == goose_ir::ErrorCode::Cancelled => {
                    exn::bail!(CliError::interrupted());
                }
                Err(_) => "Direct SQL statement".to_owned(),
            }
        } else {
            String::new()
        };
        check_interrupt()?;
        let clock = goose_ir::GlobalContext::current();
        let started_ns = clock.monotonic_ns();
        let map_df_err = |err: exn::Exn<goose_dataframe::DataFrameError>| {
            if interrupted.load(Ordering::Acquire) && err.code == goose_ir::ErrorCode::Cancelled {
                exn::Exn::new(CliError::interrupted())
            } else {
                CliError::from_dataframe(err)
            }
        };
        let stream = self.session.query(sql, &[]).map_err(map_df_err)?;
        let schema = stream.schema().clone();
        let explain_text = stream.explain_text().map(str::to_owned);
        let (batches, profile) = stream.collect_with_profile().map_err(map_df_err)?;
        if !is_read_only_sql_verb(first_word) || profile.sink_summary.is_some() {
            self.invalidate_catalog();
        }
        let wall_ms = clock.monotonic_ns().saturating_sub(started_ns) as f64 / 1e6;
        // The session keeps the finished query's scan ledger until the next query starts:
        // `progress.bytes_scanned` is decoded vector output, while `completed_scan_bytes` is
        // physical storage I/O bytes across completed scan ranges.
        let progress = self.session.progress();
        let bytes_scanned = progress
            .bytes_scanned
            .max(goose_control::aggregate_bytes_scanned(&profile));
        let io_bytes = Some(progress.completed_scan_bytes).filter(|&n| n > 0);
        Ok(QueryOutput {
            query_id: goose_control::jobs::new_job_id(),
            routing_mode: goose_control::RoutingMode::LocalScaleUp,
            wall_ms,
            total_rows: batches
                .iter()
                .map(goose_vector::RowVector::active_rows)
                .sum(),
            bytes_scanned,
            io_bytes,
            pruned_files: profile.aggregate_pruned_files(),
            file_counts_incomplete: profile.aggregate_file_counts_incomplete(),
            pruned_row_groups: profile.aggregate_pruned_row_groups(),
            profile: goose_control::execution_profile_to_dto(&profile),
            sink_summary: profile
                .sink_summary
                .as_ref()
                .map(goose_io::SinkCommitSummary::from_commit_info),
            schema,
            batches,
            plans,
            explain_text,
        })
    }

    pub(crate) fn execute_interruptible(
        self: &Arc<Self>,
        sql: &str,
        mode: &repl::ReplSettings,
        interrupt: &mut repl::Interrupt,
    ) -> exn::Result<QueryOutput, CliError> {
        let local = self.clone();
        let sql = sql.to_owned();
        let interrupted = Arc::new(AtomicBool::new(false));
        let signal = interrupted.clone();
        let explain = mode.explain;
        let mut query =
            spawn_blocking_in_context(&self.ctx, move || local.execute(&sql, explain, &signal));
        let mut progress = repl::ProgressLine::new(mode.editor.color);
        tokio::runtime::Handle::current().block_on(async {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + Duration::from_millis(151),
                Duration::from_millis(105),
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    received = interrupt.recv() => {
                        interrupted.store(true, Ordering::Release);
                        loop {
                            self.session.cancel();
                            tokio::select! {
                                _ = &mut query => break,
                                _ = tokio::time::sleep(Duration::from_millis(5)) => {}
                            }
                        }
                        received?;
                        exn::bail!(CliError::interrupted());
                    }
                    result = &mut query => {
                        let output = result
                            .map_err(|err| CliError::internal(format!("Query task failed: {err}")))??;
                        if progress.enabled() {
                            progress.finish(&self.session.progress());
                        }
                        return Ok(output);
                    }
                    _ = tick.tick(), if progress.enabled() => progress.update(&self.session.progress()),
                }
            }
        })
    }

    pub fn edit_workspace(&self, text: &str, out: &mut dyn Write) -> exn::Result<bool, CliError> {
        let mut saved = self.layers.lock();
        let mut layers = saved.clone();
        let current_spec = self.session.workspace();
        let handled = workspace::edit(
            &self.ctx,
            text,
            workspace::WorkspaceEditState {
                current: &current_spec,
                baseline: &self.baseline,
                layers: &mut layers,
                posture: self.posture.clone(),
            },
            out,
            |spec| {
                self.session
                    .apply_workspace_spec(&spec)
                    .map_err(CliError::from_dataframe)?;
                self.invalidate_catalog();
                Ok(())
            },
        )?;
        *saved = layers;
        Ok(handled)
    }

    pub(crate) fn invalidate_catalog(&self) {
        self.catalog.lock().take();
    }

    pub fn catalog_snapshot(&self) -> repl::CatalogSnapshot {
        let clock = goose_ir::GlobalContext::current();
        let now_ns = clock.monotonic_ns();
        let mut cache = self.catalog.lock();
        if let Some((_, snapshot)) = cache
            .as_ref()
            .filter(|(time_ns, _)| now_ns.saturating_sub(*time_ns) < CATALOG_CACHE_TTL_NS)
        {
            return snapshot.clone();
        }
        let snapshot = repl::CatalogSnapshot::local(&self.session);
        *cache = Some((clock.monotonic_ns(), snapshot.clone()));
        snapshot
    }
}
