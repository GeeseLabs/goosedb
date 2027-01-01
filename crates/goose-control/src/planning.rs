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

mod guard;
mod preview;
mod schema_provider;

use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::SinkFormat;
use goose_ir::display::ExplainNode;
use goose_session::SessionContext;
use goose_sql::ExplainOptions;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;

pub(crate) use self::guard::extract_goose_scan_uris;
pub(crate) use self::preview::QueryPreview;
use self::schema_provider::PivotDiscovery;
use crate::ControlError;
use crate::ControlPlane;
use crate::PoolConfig;
use crate::catalog::CatalogState;

/// Diagnostics requested by the caller that consumes the prepared statement.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PlanCapture {
    None,
    Trees,
    Trace,
}

pub struct PreparedSql {
    pub(crate) evaluated_statement_clock: bool,
    pub(crate) referenced_tables: Option<Vec<String>>,
    pub(crate) admission_trace: Option<goose_optimizer::JoinTrace>,
    pub(crate) discovery_snapshot: Option<Arc<CatalogState>>,
    pub(crate) explain: Option<ExplainOptions>,
    pub logical_tree: Option<Box<ExplainNode>>,
    pub optimized: goose_optimizer::PreRoutingPlan,
    pub sink: Option<Box<goose_ir::SinkSpec>>,
    pub bytes: u64,
}

pub enum PreparedStatement {
    Plan(PreparedSql),
    Direct(SqlStatement),
}

impl PreparedStatement {
    pub fn bytes(&self) -> u64 {
        match self {
            Self::Plan(p) => p.bytes,
            Self::Direct(_) => 0,
        }
    }
}

pub struct AdmissionPlan {
    pub prepared: PreparedStatement,
    pub(crate) sources: std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
    pub(crate) catalog_revision: u64,
    pub(crate) adhoc_epoch: u64,
    pub(crate) cache_probe: Option<crate::result_cache::CacheProbe>,
}

impl AdmissionPlan {
    pub(crate) fn valid_for(&self, state: &CatalogState) -> bool {
        if self.catalog_revision != state.session.catalog_revision
            || self.adhoc_epoch != state.adhoc_epoch
        {
            return false;
        }
        let effective = state.session.effective_catalog();
        self.sources.len() == effective.len()
            && self.sources.iter().all(|(name, source)| {
                effective
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, source))
            })
    }
}

impl ControlPlane {
    pub(crate) fn prepare_discovered_sql(
        &self,
        sql: &str,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(Arc<CatalogState>, PreparedStatement), ControlError> {
        let snapshot = {
            let _gate = self.catalog_update.read();
            self.sync_adhoc_epoch()?;
            Arc::new(self.snapshot_for_binding(cancel))
        };
        let mut prepared = self.prepare_sql(sql, &snapshot, PlanCapture::Trees)?;
        if let PreparedStatement::Plan(plan) = &mut prepared {
            plan.discovery_snapshot = Some(snapshot.clone());
        }
        Ok((snapshot, prepared))
    }

    pub(crate) fn snapshot_for_binding(
        &self,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> CatalogState {
        let state = self.catalog.read_state();
        CatalogState {
            session: state.session.fork_for_discovery(cancel),
            adhoc_epoch: self
                .adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
        }
    }

    pub(crate) fn check_discovery_snapshot(
        &self,
        snapshot: &CatalogState,
        plan: &LogicalPlan,
    ) -> exn::Result<(), ControlError> {
        let state = self.catalog.read_state();
        // A durable publication can replace the files behind an otherwise
        // identical descriptor. Registered memory sources have Arc identity.
        let changed = self
            .adhoc_write_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            != snapshot.adhoc_epoch
            || plan.referenced_tables().iter().any(|name| {
                match (
                    snapshot.session.catalog().get(name),
                    state.session.catalog().get(name),
                ) {
                    (Some(old), Some(current)) => !Arc::ptr_eq(old, current),
                    (None, None) => false,
                    _ => true,
                }
            });
        if changed {
            exn::bail!(ControlError::cas_conflict(
                "Catalog changed during PIVOT discovery"
            ));
        }
        Ok(())
    }

    pub(crate) fn inspection_snapshot(&self) -> exn::Result<(Self, CatalogState), ControlError> {
        let _gate = self.catalog_update.read();
        let control = self.catalog_context();
        control.sync_adhoc_epoch()?;
        let state = control.snapshot_for_binding(None);
        Ok((control, state))
    }

    pub(crate) fn prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
    ) -> exn::Result<PreparedStatement, ControlError> {
        self.try_prepare_sql(sql, state, capture, true)?
            .ok_or_else(|| {
                ControlError::internal("PIVOT discovery was unexpectedly deferred").into()
            })
    }

    /// Returns None only when the binder actually needs data to resolve a PIVOT.
    /// Ordinary binding and explicit PIVOT value lists finish in one pass.
    pub(crate) fn try_prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
        discover: bool,
    ) -> exn::Result<Option<PreparedStatement>, ControlError> {
        let requested = std::cell::Cell::new(false);
        let session = &state.session;
        let mut provider = self.schema_provider(
            state,
            if discover {
                PivotDiscovery::Execute
            } else {
                PivotDiscovery::Defer(&requested)
            },
        );
        provider.create_namespaces = capture == PlanCapture::Trees;
        let mut binder = SqlBinder::new(&provider);
        let statement = binder.sql_to_statement(sql);
        if requested.get() {
            return Ok(None);
        }
        let bound = session.runtime_statement(
            statement.map_err(|e| self.adapt_stateless_error(ControlError::from_statement(e)))?,
        );
        if !discover && bound.is_dynamic_pivot() {
            return Ok(None);
        }
        self.authorize_statement(state, &bound)?;
        let bound = session
            .resolve_dynamic_pivot(bound)
            .map_err(ControlError::from_dataframe)?;
        self.validate_statement_output(&state.session, &bound)?;
        session
            .validate_statement_location(&bound)
            .map_err(ControlError::from_dataframe)?;
        let (logical, sink, explain) = match bound {
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => (plan, None, None),
            SqlStatement::Sink { input, spec } => (input, Some(spec), None),
            SqlStatement::Explain { statement, options } => match *statement {
                SqlStatement::Query(plan) => (plan, None, Some(options)),
                SqlStatement::Sink { input, spec } => (input, Some(spec), Some(options)),
                dml @ (SqlStatement::Delete { .. }
                | SqlStatement::Update { .. }
                | SqlStatement::Merge { .. }) => {
                    return Ok(Some(PreparedStatement::Direct(SqlStatement::Explain {
                        statement: Box::new(dml),
                        options,
                    })));
                }
                SqlStatement::DynamicPivot(_) => {
                    unreachable!("dynamic pivot resolved during binding")
                }
                _ => unreachable!("EXPLAIN binder validates inner statement"),
            },
            direct @ (SqlStatement::CreateView { .. }
            | SqlStatement::DropView { .. }
            | SqlStatement::Context(_)
            | SqlStatement::LoadSample(_)
            | SqlStatement::DescribeTable { .. }
            | SqlStatement::DescribeQuery { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::CloneTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::TruncateTable { .. }
            | SqlStatement::CreateSchema { .. }
            | SqlStatement::DropSchema { .. }
            | SqlStatement::AlterTable { .. }
            | SqlStatement::RenameTable { .. }
            | SqlStatement::Delete { .. }
            | SqlStatement::Update { .. }
            | SqlStatement::Merge { .. }
            | SqlStatement::NoOp { .. }) => return Ok(Some(PreparedStatement::Direct(direct))),
        };
        self.prepare_logical_plan(
            logical,
            sink,
            explain,
            capture,
            session,
            binder.evaluated_statement_clock(),
        )
        .map(|plan| Some(PreparedStatement::Plan(plan)))
    }

    pub(crate) fn prepare_sample_load(
        &self,
        state: &CatalogState,
        spec: &goose_sql::SampleLoadSpec,
        create_namespaces: bool,
    ) -> exn::Result<Vec<goose_session::SampleLoadTable>, ControlError> {
        let mut provider = self.schema_provider(state, PivotDiscovery::Reject);
        provider.create_namespaces = create_namespaces;
        let tables = state
            .session
            .plan_sample_load(spec, &provider)
            .map_err(ControlError::from_dataframe)?;
        for table in tables.iter().filter(|table| !table.skipped) {
            if table.sink.format != SinkFormat::Memory {
                self.check_output(
                    &state.session,
                    table.sink.table_name.as_deref(),
                    &table.sink.target_path,
                )?;
                self.validate_durable_output(&table.sink.target_path)?;
            }
        }
        if self.mode == "serve"
            && tables
                .iter()
                .any(|t| !t.skipped && t.sink.format == goose_ir::SinkFormat::Memory)
        {
            exn::bail!(crate::execution::stateless_temp_error());
        }
        Ok(tables)
    }

    pub(crate) fn prepare_logical_plan(
        &self,
        logical: LogicalPlan,
        mut sink: Option<Box<goose_ir::SinkSpec>>,
        explain: Option<ExplainOptions>,
        capture: PlanCapture,
        session: &SessionContext,
        evaluated_statement_clock: bool,
    ) -> exn::Result<PreparedSql, ControlError> {
        if let Some(spec) = sink.as_deref_mut()
            && spec.format != goose_ir::SinkFormat::Memory
            && spec.format.custom_driver().is_none()
            && crate::catalog::is_relative_local_sink(&spec.target_path)
        {
            let resolved =
                goose_io::absolute_local_path(&spec.target_path).map_err(ControlError::from_io)?;
            spec.target_path = resolved
                .to_str()
                .ok_or_else(|| ControlError::invalid_sql("Sink path must be UTF-8"))?
                .to_owned();
            session
                .location_policy()
                .check_write_path(&spec.target_path)
                .map_err(ControlError::from_io)?;
        }
        // The optimizer takes ownership of the bound plan. Capture its original tree
        // only for callers that return it, before the first rewrite.
        let referenced_tables = Some(logical.referenced_tables());
        let logical_tree = (capture != PlanCapture::None).then(|| {
            let tree = logical.explain_tree();
            Box::new(match sink.as_ref() {
                Some(spec) => spec.explain_node(tree),
                None => tree,
            })
        });
        let need_rbo_trace = capture == PlanCapture::Trace
            || (capture != PlanCapture::None && explain.is_some_and(|options| options.verbose));
        session
            .prepare_statistics(&logical)
            .map_err(ControlError::from_dataframe)?;
        let optimized = session
            .optimizer()
            .optimize_pre_routing(logical, Some(session), need_rbo_trace)
            .map_err(ControlError::from)?;
        let effective_cat = session.effective_catalog();
        let bytes = crate::cluster::estimate_logical_scan_bytes_with_stats(
            &optimized.plan,
            &effective_cat,
            Some(session),
        );
        Ok(PreparedSql {
            evaluated_statement_clock,
            referenced_tables,
            admission_trace: need_rbo_trace.then(goose_optimizer::JoinTrace::default),
            discovery_snapshot: None,
            explain,
            logical_tree,
            optimized,
            sink,
            bytes,
        })
    }

    pub(crate) fn admission_plan(
        &self,
        sql: &str,
        cfg: &PoolConfig,
        cap: Option<u64>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let gate = self.catalog_update.read();
        self.sync_adhoc_epoch()?;
        let live = self.catalog.read_state();
        if let Some(prepared) = self.try_prepare_sql(sql, &live, PlanCapture::Trees, false)? {
            return self.route_admission(&live, prepared, cfg, cap);
        }
        drop(live);
        drop(gate);
        let (snapshot, prepared) = self.prepare_discovered_sql(sql, cancel)?;
        self.route_admission(&snapshot, prepared, cfg, cap)
    }

    fn route_admission(
        &self,
        state: &CatalogState,
        mut prepared: PreparedStatement,
        cfg: &PoolConfig,
        cap: Option<u64>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let bytes = prepared.bytes();
        if let Some(cap) = cap.filter(|&cap| bytes > cap) {
            exn::bail!(ControlError::new(
                ErrorCode::QuotaExceeded,
                format!("Estimated scan of {bytes} bytes exceeds max_scan_bytes {cap}"),
            ));
        }
        let sources = state.session.effective_catalog();
        let cache_probe = if self.result_cache.is_active()
            && let PreparedStatement::Plan(p) = &prepared
            && p.sink.is_none()
            && p.explain.is_none()
            && p.discovery_snapshot.is_none()
        {
            let out_schema = p.optimized.plan.schema();
            self.extract_result_cache_probe(
                p.evaluated_statement_clock,
                &p.optimized.plan,
                &out_schema,
                state,
                &sources,
            )
        } else {
            None
        };
        let need = match &mut prepared {
            PreparedStatement::Plan(p) if !p.explain.is_some_and(|options| !options.analyze) => {
                let trace = p.admission_trace.take().map(std::cell::RefCell::new);
                let demand = self.worker_demand(
                    crate::routing::RouteTarget {
                        plan: &p.optimized.plan,
                        sink: p.sink.as_deref(),
                        bytes,
                    },
                    cfg,
                    state,
                    trace.as_ref(),
                );
                p.admission_trace = trace.map(std::cell::RefCell::into_inner);
                demand
            }
            _ => Default::default(),
        };
        Ok((
            AdmissionPlan {
                prepared,
                sources,
                catalog_revision: state.session.catalog_revision,
                adhoc_epoch: state.adhoc_epoch,
                cache_probe,
            },
            need,
        ))
    }
}

#[cfg(feature = "test-utils")]
impl ControlPlane {
    /// Prepares `sql` against a read snapshot of the shared control-plane catalog for tests.
    pub fn prepare_sql_for_test(
        &self,
        sql: &str,
        capture: PlanCapture,
    ) -> exn::Result<PreparedStatement, ControlError> {
        let state = self.catalog.read_state();
        self.prepare_sql(sql, &state, capture)
    }

    pub fn try_prepare_sql_for_test(
        &self,
        sql: &str,
        capture: PlanCapture,
        discover: bool,
    ) -> exn::Result<Option<PreparedStatement>, ControlError> {
        let state = self.catalog.read_state();
        self.try_prepare_sql(sql, &state, capture, discover)
    }

    pub fn admission_plan_for_test(
        &self,
        sql: &str,
        cfg: &PoolConfig,
        cap: Option<u64>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        self.admission_plan(sql, cfg, cap, cancel)
    }
}
