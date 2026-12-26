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

//! Durable sink publication, catalog registration, and stateless-mode error adaptation.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SqlStatement;

use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::catalog;
use crate::planning::PreparedStatement;

#[derive(Clone)]
pub(crate) struct SinkRegistration {
    pub(super) table_name: Option<String>,
    pub(super) target_location: String,
    pub(super) format: SinkFormat,
    pub(super) options: goose_ir::SinkOptions,
    pub(super) partition_by: Vec<String>,
    pub(super) credentials: goose_io::credentials::StorageCredentials,
}

pub(super) struct CatalogSinkCommitter {
    pub(super) control: ControlPlane,
    pub(super) update: Option<Box<SinkRegistration>>,
    pub(super) refresh_error: parking_lot::Mutex<Option<exn::Exn<ControlError>>>,
    pub(super) cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl std::fmt::Debug for CatalogSinkCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CatalogSinkCommitter")
    }
}

impl goose_io::storage_provider::SinkCommitter for CatalogSinkCommitter {
    fn commit(
        &self,
        config: &goose_io::SinkConfig,
        schema: &Schema,
        outcomes: Vec<goose_io::DriverSinkOutcome>,
    ) -> exn::Result<goose_io::SinkCommitSummary, goose_io::IoError> {
        let snapshot = &self.control.catalog_update.snapshot;
        let _publish = match goose_vector::QueryDeadline::current().remaining_ms() {
            Some(ms) => snapshot
                .try_write_for(std::time::Duration::from_millis(ms))
                .ok_or_else(|| {
                    goose_io::IoError::new(ErrorCode::Timeout, "Query timed out waiting to publish")
                })?,
            None => snapshot.write(),
        };
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(goose_io::IoError::new(
                ErrorCode::Timeout,
                "Query timed out before sink publication"
            ));
        }
        if self
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            exn::bail!(goose_io::IoError::new(
                ErrorCode::Cancelled,
                "Query cancelled before sink publication"
            ));
        }
        let summary = goose_io::commit_sink(config, schema, outcomes)?;
        self.control
            .publish_storage_changes([config.target_location()]);
        if let Some(update) = &self.update {
            // The executor must disarm its staging cleanup once storage has committed,
            // even if reopening the published table fails.
            *self.refresh_error.lock() = self
                .control
                .register_committed_sink((**update).clone())
                .err();
        }
        Ok(summary)
    }
}

impl PreparedStatement {
    pub(super) fn can_stage_create(&self) -> bool {
        let PreparedStatement::Plan(plan) = self else {
            return false;
        };
        let Some(spec) = &plan.sink else {
            return false;
        };
        spec.table_name.is_some()
            && spec.write_mode == goose_ir::SinkWriteMode::ErrorIfExists
            && !matches!(spec.format, SinkFormat::Memory | SinkFormat::Custom(_))
            // The catalog publishes a table without a location before the query runs.
            && !spec.target_path.is_empty()
            // Local writers stage in a separate directory. Remote directory sinks can
            // write final object keys while the pipeline is still running.
            && !goose_io::is_remote_uri(&spec.target_path)
    }
}

impl ControlPlane {
    pub(crate) fn validate_durable_output(&self, location: &str) -> exn::Result<(), ControlError> {
        if self.mode == "serve" && catalog::is_relative_local_sink(location) {
            exn::bail!(ControlError::invalid_sql(
                "Relative local output paths are not supported on 'goose serve'; write to a mounted catalog, remote URI, or an absolute shared path",
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_stateless_sql(&self, sql: &str) -> exn::Result<(), ControlError> {
        if self.mode == "serve" && goose_sql::mutates_temp_tables(sql) {
            exn::bail!(stateless_temp_error());
        }
        Ok(())
    }

    pub(crate) fn validate_statement_output(
        &self,
        session: &SessionContext,
        statement: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        let output = match statement {
            SqlStatement::CreateTable {
                temporary: false,
                format,
                name,
                location,
                ..
            } if *format != SinkFormat::Memory => Some((Some(name.as_str()), location.as_str())),
            SqlStatement::CloneTable { name, location, .. } => {
                Some((Some(name.as_str()), location.as_str()))
            }
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                options: goose_sql::ExplainOptions { analyze: true, .. },
                sink: Some(spec),
                ..
            } if spec.format != SinkFormat::Memory => {
                Some((spec.table_name.as_deref(), spec.target_path.as_str()))
            }
            SqlStatement::LoadSample(spec) => {
                spec.destination.location().map(|path| (None, path.trim()))
            }
            SqlStatement::Context(statement) => match statement.as_ref() {
                goose_sql::ContextStatement::RegisterTable { location, .. } => {
                    Some((None, location.as_str()))
                }
                goose_sql::ContextStatement::Optimize {
                    target: Some(goose_sql::ContextTarget::Location(location)),
                    ..
                } => {
                    self.check_maintain_output(session, None, location)?;
                    self.validate_durable_output(location)?;
                    None
                }
                _ => None,
            },
            SqlStatement::Delete {
                table,
                explain: None,
                ..
            }
            | SqlStatement::Update {
                table,
                explain: None,
                ..
            }
            | SqlStatement::Merge {
                table,
                explain: None,
                ..
            } => {
                if let Some(location) = session
                    .dml_output_location(table)
                    .map_err(ControlError::from_dataframe)?
                {
                    self.check_output(session, Some(table), &location)?;
                    self.validate_durable_output(&location)?;
                }
                None
            }
            _ => None,
        };
        if let Some((name, location)) = output {
            self.check_output(session, name, location)?;
            self.validate_durable_output(location)?;
        }
        Ok(())
    }

    pub(super) fn register_committed_sink(
        &self,
        sink: SinkRegistration,
    ) -> exn::Result<(), ControlError> {
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let mut changes = if sink.format == SinkFormat::Goose {
            self.catalog.refresh_goose_readers(
                &staged,
                |path| goose_io::same_storage_location(path, &sink.target_location),
                sink.table_name.as_deref(),
            )?
        } else {
            Default::default()
        };
        if let Some(name) = sink.table_name {
            let explicit_location = sink.options.explicit_location;
            let mut record = staged
                .register_sink_location_with_options(
                    name,
                    &sink.target_location,
                    sink.format,
                    sink.partition_by,
                    sink.credentials,
                    sink.options,
                )
                .map_err(|e| {
                    let msg = format!("Sink committed but catalog refresh failed: {e}");
                    e.raise(ControlError::internal(msg))
                })?;
            record.sink_options.explicit_location = explicit_location;
            changes.records.push(record);
        }
        self.catalog.install_storage_changes(
            &staged,
            changes,
            self.adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
        );
        Ok(())
    }

    pub(super) fn prepare_durable_sink(
        &self,
        state: &catalog::CatalogState,
        spec: &goose_ir::SinkSpec,
        stage_create: bool,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<PreparedDurableSink, ControlError> {
        let guard = &state.session;
        self.check_output(guard, spec.table_name.as_deref(), &spec.target_path)?;
        let target_rec = spec
            .table_name
            .as_deref()
            .and_then(|name| state.table_record(name))
            .or_else(|| {
                let location = spec.target_path.trim_end_matches('/');
                let (name, _) = state
                    .registrations
                    .iter()
                    .find(|(_, stamp)| stamp.location.trim_end_matches('/') == location)?;
                state.table_record(name)
            });
        let table_creds = target_rec
            .map(|record| record.storage_credentials())
            .unwrap_or_default();
        // A REST table is published by its catalog session, which only the sink has.
        let rest = spec
            .options
            .iceberg_catalog
            .as_ref()
            .is_some_and(|catalog| catalog.kind == goose_ir::plan::IcebergCatalogKind::Rest);
        let effective_creds = if !table_creds.is_empty() && !rest {
            table_creds
        } else {
            guard
                .credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
                .map_err(ControlError::from_io)?
        };
        let effective_creds = effective_creds.with_location_policy(guard.location_policy().clone());
        let runtime = goose_io::IoStorageProvider::with_credentials(effective_creds.clone())
            .with_spill_dir(self.spill_dir.clone())
            .with_remote_spill_uri(self.remote_spill_uri.clone())
            .with_format_registry(Arc::clone(guard.format_registry()));
        let runtime = guard.configure_sink_runtime(runtime, spec);
        let table_name = guard.sink_registration_name(spec);
        let mut post = (table_name.is_some() || spec.format == SinkFormat::Goose).then(|| {
            Box::new(SinkRegistration {
                table_name: table_name.map(str::to_owned),
                target_location: spec.target_path.clone(),
                format: spec.format.clone(),
                options: spec.options.clone(),
                partition_by: spec.partition_by.clone(),
                credentials: effective_creds,
            })
        });
        let staged_commit = stage_create.then(|| {
            Arc::new(CatalogSinkCommitter {
                control: self.clone(),
                update: post.take(),
                refresh_error: Default::default(),
                cancel,
            })
        });
        let runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(match &staged_commit {
            Some(commit) => runtime.with_committer(commit.clone()),
            None => runtime,
        });
        Ok(PreparedDurableSink {
            post_commit: post,
            runtime,
            staged_commit,
        })
    }

    pub(crate) fn adapt_stateless_error(
        &self,
        err: exn::Exn<ControlError>,
    ) -> exn::Exn<ControlError> {
        if self.mode != "serve" {
            return err;
        }
        let Some(message) = rewrite_stateless_temp_hint(&err.message) else {
            return err;
        };
        let mut mapped = (*err).clone();
        mapped.message = message;
        if let Some(report) = mapped.report.as_deref_mut() {
            report.message = mapped.message.clone();
            for cause in &mut report.causes {
                if let Some(rewritten) = rewrite_stateless_temp_hint(&cause.message) {
                    cause.message = rewritten;
                }
            }
        }
        err.raise(mapped)
    }
}

pub(super) struct PreparedDurableSink {
    pub(super) post_commit: Option<Box<SinkRegistration>>,
    pub(super) runtime: Arc<dyn goose_vector::SinkRuntime>,
    pub(super) staged_commit: Option<Arc<CatalogSinkCommitter>>,
}

pub(crate) fn stateless_temp_error() -> ControlError {
    ControlError::invalid_sql(
        "Stateless serve does not persist temporary tables or views across requests. Use a WITH CTE, CREATE VIEW (on a writable catalog mount), or write to a mounted .goose or Iceberg table",
    )
}

fn rewrite_stateless_temp_hint(message: &str) -> Option<String> {
    if let Some(prefix) =
        message.strip_suffix(", specify LOCATION '<path>', or use CREATE TEMP TABLE")
    {
        return Some(format!("{prefix} or specify LOCATION '<path>'"));
    }
    if let Some(prefix) = message.strip_suffix(". Use CREATE TEMP TABLE AS for memory") {
        return Some(prefix.to_owned());
    }
    if message == "Use CREATE TEMP TABLE for in-memory tables" {
        return Some(stateless_temp_error().message);
    }
    if let Some(prefix) = message.strip_suffix(" or use CREATE TEMP VIEW") {
        return Some(prefix.to_owned());
    }
    None
}
