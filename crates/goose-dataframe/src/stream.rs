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

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;

use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlan;
use goose_exec::PhysicalPlanner;
use goose_exec::metrics::CardinalitySummary;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::StatisticsProvider;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_optimizer::OptimizationResult;
use goose_optimizer::PricedSubset;
use goose_vector::RowVector;
use goose_vector::TableSource;

use crate::DataFrameError;
use crate::SessionContext;

pub(crate) struct PlannedQuery<'a> {
    pub(crate) ctx: &'a SessionContext,
    pub(crate) plan: LogicalPlan,
    pub(crate) sink: Option<SinkSpec>,
}

/// Pull-based query result. Dropping the stream cancels any active local producer.
pub struct RecordBatchStream {
    schema: Schema,
    batches: RecordBatchSource,
}

type SourceCatalog = HashMap<String, Arc<dyn TableSource>>;

type LazyStreamStart = Box<dyn FnOnce() -> exn::Result<RecordBatchStream, DataFrameError> + Send>;

enum RecordBatchSource {
    Lazy(Option<LazyStreamStart>),
    Pull(goose_exec::PhysicalPlanStream),
    Distributed(DistributedPull),
    Collected {
        batches: std::vec::IntoIter<RowVector>,
        profile: Box<ExecutionProfile>,
    },
}

struct DistributedPull {
    batches: Option<mpsc::Receiver<(RowVector, mpsc::Sender<()>)>>,
    producer: Option<JoinHandle<exn::Result<ExecutionProfile, DataFrameError>>>,
    cancelled: Arc<AtomicBool>,
    profile: Option<Box<ExecutionProfile>>,
}

impl Drop for DistributedPull {
    fn drop(&mut self) {
        if let Some(producer) = self.producer.take() {
            self.cancelled.store(true, Ordering::Release);
            self.batches.take();
            let _ = producer.join();
        }
    }
}

impl Iterator for DistributedPull {
    type Item = exn::Result<RowVector, DataFrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Ok((batch, receipt)) = self.batches.as_ref()?.recv() {
            if receipt.send(()).is_ok() {
                return Some(Ok(batch));
            }
        }
        self.batches.take();
        let result = self.producer.take()?.join().unwrap_or_else(|_| {
            Err(DataFrameError::internal("Distributed result producer panicked").into())
        });
        match result {
            Ok(profile) => {
                self.profile = Some(Box::new(profile));
                None
            }
            Err(error) => Some(Err(error)),
        }
    }
}

impl RecordBatchStream {
    pub(crate) fn lazy(
        schema: Schema,
        start: impl FnOnce() -> exn::Result<Self, DataFrameError> + Send + 'static,
    ) -> Self {
        Self {
            schema,
            batches: RecordBatchSource::Lazy(Some(Box::new(start))),
        }
    }

    pub(crate) fn pull(schema: Schema, stream: goose_exec::PhysicalPlanStream) -> Self {
        Self {
            schema,
            batches: RecordBatchSource::Pull(stream),
        }
    }

    pub(crate) fn distributed(
        schema: Schema,
        cancelled: Arc<AtomicBool>,
        deadline: goose_vector::QueryDeadline,
        run: impl FnOnce(
            goose_exec::engine::RootOutput,
        ) -> exn::Result<ExecutionProfile, DataFrameError>
        + Send
        + 'static,
    ) -> exn::Result<Self, DataFrameError> {
        // Each root producer holds its charged batch until the reader takes it.
        let (sender, batches) = mpsc::channel();
        let flag = cancelled.clone();
        let output = Arc::new(move |batch| {
            let (receipt, acknowledged) = mpsc::channel();
            sender
                .send((batch, receipt))
                .map_err(|_| goose_exec::ExecError::cancelled("Result stream closed"))?;
            loop {
                match acknowledged.recv_timeout(Duration::from_millis(50)) {
                    Ok(()) => return Ok(()),
                    Err(mpsc::RecvTimeoutError::Timeout) if deadline.remaining_ms() == Some(0) => {
                        return Err(
                            goose_exec::ExecError::cancelled("Query deadline expired").into()
                        );
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) if !flag.load(Ordering::Acquire) => {}
                    Err(_) => {
                        return Err(goose_exec::ExecError::cancelled(
                            "Result stream closed or cancelled",
                        )
                        .into());
                    }
                }
            }
        });
        let producer = std::thread::Builder::new()
            .name("goose-distributed-result".into())
            .spawn(move || run(output))
            .map_err(|e| {
                DataFrameError::internal(format!("Could not start distributed result stream: {e}"))
            })?;
        Ok(Self {
            schema,
            batches: RecordBatchSource::Distributed(DistributedPull {
                batches: Some(batches),
                producer: Some(producer),
                cancelled,
                profile: None,
            }),
        })
    }

    pub(crate) fn collected(
        schema: Schema,
        batches: Vec<RowVector>,
        profile: ExecutionProfile,
    ) -> Self {
        Self {
            schema,
            batches: RecordBatchSource::Collected {
                batches: batches.into_iter(),
                profile: Box::new(profile),
            },
        }
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Returns the profile after the result has been consumed to completion.
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        match &self.batches {
            RecordBatchSource::Lazy(_) => None,
            RecordBatchSource::Distributed(stream) => stream.profile.as_deref(),
            RecordBatchSource::Pull(stream) => stream.profile(),
            RecordBatchSource::Collected { batches, profile } if batches.as_slice().is_empty() => {
                Some(profile)
            }
            RecordBatchSource::Collected { .. } => None,
        }
    }
}

impl Iterator for RecordBatchStream {
    type Item = exn::Result<RowVector, DataFrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let RecordBatchSource::Lazy(starter) = &mut self.batches {
            let start = starter.take()?;
            match start() {
                Ok(stream) => self.batches = stream.batches,
                Err(error) => return Some(Err(error)),
            }
        }
        match &mut self.batches {
            RecordBatchSource::Lazy(_) => None,
            RecordBatchSource::Distributed(stream) => stream.next(),
            RecordBatchSource::Pull(stream) => stream
                .next()
                .map(|result| result.map_err(DataFrameError::from_exec)),
            RecordBatchSource::Collected { batches, .. } => batches.next().map(Ok),
        }
    }
}

impl SessionContext {
    /// Capture local subset prices and, optionally, measure that same optimized SELECT.
    #[doc(hidden)]
    pub fn assess_join_estimates(
        &self,
        sql: &str,
        analyze: bool,
    ) -> exn::Result<(Vec<PricedSubset>, Option<CardinalitySummary>), DataFrameError> {
        let _context = self.enter_context();
        let crate::context::StatementPlan { plan, sink, state } = self.query_logical_plan(sql)?;
        if sink.is_some() {
            exn::bail!(DataFrameError::invalid_sql(
                "Join assessment requires a read-only query"
            ));
        }
        let query = PlannedQuery {
            ctx: self,
            plan,
            sink: None,
        };
        let mut result = query.optimization_trace()?;
        let summary = if analyze {
            let mut memo = result.take_memo();
            let (physical, catalog) =
                self.plan_optimized_with_sink_and_memo(&result.plan, None, &mut memo, false)?;
            let estimates = goose_exec::CardinalityProfile::new(&result.plan, self);
            let (_, profile) = self.with_statement_config(state.as_deref(), None, |config| {
                self.execute_physical_with_catalog(config, &physical, catalog)
            })?;
            Some(estimates.summary(&profile))
        } else {
            None
        };
        Ok((result.join_subsets, summary))
    }

    pub(crate) fn plan_optimized_with_sink_and_memo(
        &self,
        opt: &LogicalPlan,
        sink: Option<&SinkSpec>,
        memo: &mut goose_ir::memo::PlanMemo,
        schema_only: bool,
    ) -> exn::Result<(PhysicalPlan, SourceCatalog), DataFrameError> {
        let catalog = self.catalog_for_logical_plan(opt, schema_only)?;
        let planner = PhysicalPlanner::new_with_stats(self.config(), &catalog, Some(self));
        let (physical, _, _) = planner
            .plan_optional_sink_with_memo_and_trace(opt, sink, memo, 1, false, false)
            .map_err(DataFrameError::from_exec)?;
        Ok((physical, catalog))
    }

    /// Plans an already-optimized logical plan for `workers` and renders its physical plan tree.
    #[doc(hidden)]
    pub fn physical_plan_display_for_optimized(
        &self,
        opt: &LogicalPlan,
        workers: usize,
    ) -> exn::Result<String, DataFrameError> {
        let _context = self.enter_context();
        let catalog = self.catalog_for_plan_tables(&opt.referenced_tables(), true)?;
        let (physical, _) = PhysicalPlanner::new_with_stats(self.config(), &catalog, Some(self))
            .plan_with_choices(opt, workers.max(1), false)
            .map_err(DataFrameError::from_exec)?;
        let pruning = physical
            .scan_pruning(&catalog)
            .map_err(DataFrameError::from_exec)?;
        Ok(physical.explain_tree(&pruning).render(ExplainFormat::Text))
    }
}

impl PlannedQuery<'_> {
    pub(crate) fn schema(&self) -> Schema {
        if self.sink.is_some() {
            SinkSpec::output_schema()
        } else {
            self.plan.schema()
        }
    }
    pub(crate) fn optimization_trace(&self) -> exn::Result<OptimizationResult, DataFrameError> {
        self.ctx.prepare_statistics(&self.plan)?;
        self.ctx
            .optimizer()
            .optimize_with_trace_and_stats(self.plan.clone(), Some(self.ctx))
            .map_err(|e| exn::Exn::new(DataFrameError::from(e)))
    }

    pub(crate) fn explain(
        &self,
        verbose: bool,
        format: ExplainFormat,
    ) -> exn::Result<String, DataFrameError> {
        let (opt, trace, mut memo) = if verbose {
            let mut result = self.optimization_trace()?;
            let trace = result.format_trace();
            let memo = result.take_memo();
            (result.plan, Some(trace), memo)
        } else {
            let (opt, memo) = self.ctx.optimize_owned_plan_with_memo(self.plan.clone())?;
            (opt, None, memo)
        };
        let tables = opt.referenced_tables();
        let catalog = self.ctx.catalog_for_plan_tables(&tables, true)?;
        let (physical, choices, _) =
            PhysicalPlanner::new_with_stats(self.ctx.config(), &catalog, Some(self.ctx))
                .plan_optional_sink_with_memo_and_trace(
                    &opt,
                    self.sink.as_ref(),
                    &mut memo,
                    1,
                    true,
                    false,
                )
                .map_err(DataFrameError::from_exec)?;
        let pruning = physical
            .scan_pruning(&catalog)
            .map_err(DataFrameError::from_exec)?;

        // Source totals precede projection and filtering. Repeated scans share one entry.
        let mut text = String::new();
        for table in tables {
            let Some(stats) = self.ctx.table_stats(&table) else {
                continue;
            };
            if stats.num_rows.is_none() && stats.total_byte_size.is_none() {
                continue;
            }
            let _ = write!(text, "\n{table}:");
            if let Some(rows) = stats.num_rows {
                let _ = write!(text, " rows={rows}");
            }
            if let Some(bytes) = stats.total_byte_size {
                let _ = write!(text, " bytes={bytes}");
            }
        }
        let wrap_sink = |node: ExplainNode| match self.sink.as_ref() {
            Some(spec) => spec.explain_node(node),
            None => node,
        };
        let tree = ExplainNode::plans(
            verbose.then(|| wrap_sink(self.plan.explain_tree())),
            wrap_sink(opt.explain_tree()),
            physical.explain_tree(&pruning),
        )
        .optional("optimization_trace", trace)
        .optional(
            "physical_alternatives",
            (!choices.is_empty()).then(|| choices.join("\n")),
        )
        .optional("source_estimates", (!text.is_empty()).then_some(text));
        Ok(tree.render_redacted(format, goose_io::redact_uri_in_text))
    }

    pub(crate) fn collect_with_profile(
        self,
        state: Option<&crate::context::StatementState>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.ctx.enter_context();
        let sink_meta = self
            .sink
            .as_ref()
            .map(|spec| (spec.clone(), self.plan.schema()));
        let Self {
            ctx,
            plan,
            mut sink,
        } = self;
        ctx.with_statement_config(state, sink_meta, |config| {
            let created = match &mut sink {
                Some(spec) => ctx.create_assigned_table(spec, &plan.schema())?,
                None => None,
            };
            let run = || {
                let (logical, mut memo) = ctx.optimize_owned_plan_with_memo(plan)?;
                let (phys, catalog) = ctx.plan_optimized_with_sink_and_memo(
                    &logical,
                    sink.as_ref(),
                    &mut memo,
                    false,
                )?;
                ctx.execute_physical_with_catalog(config, &phys, catalog)
            };
            crate::context::finish_created_table(created, run())
        })
    }

    /// Optimizes and physically plans the query immediately, deferring execution startup
    /// (and background producer threads) until the returned stream is first polled.
    pub(crate) fn prepare_lazy_stream(
        self,
        register: impl FnOnce(goose_exec::StreamCancelHandle) + Send + 'static,
    ) -> exn::Result<RecordBatchStream, DataFrameError> {
        let _context = self.ctx.enter_context();
        let (exec_config, schema, physical, catalog) =
            self.ctx.with_execution_config(None, |config| {
                let (opt, mut memo) = self.ctx.optimize_owned_plan_with_memo(self.plan)?;
                let schema = opt.schema();
                let (physical, catalog) = self
                    .ctx
                    .plan_optimized_with_sink_and_memo(&opt, None, &mut memo, false)?;
                Ok((config.clone(), schema, physical, catalog))
            })?;
        let mut exec_ctx = self.ctx.fork();
        exec_ctx.cancel_flag = self.ctx.cancel_flag.clone();
        exec_ctx.query_pool = self.ctx.query_pool.clone();
        exec_ctx.spill_account = self.ctx.spill_account.clone();
        exec_ctx.config = exec_config;
        let exec_schema = schema.clone();
        Ok(RecordBatchStream::lazy(schema, move || {
            let _context = exec_ctx.enter_context();
            let _deadline = exec_ctx.config.query_deadline.enter();
            let _budget = exec_ctx.config.scan_byte_budget.enter();
            let stream = exec_ctx.execute_physical_stream(
                &exec_ctx.config,
                physical,
                exec_schema,
                catalog,
            )?;
            if let RecordBatchSource::Pull(local) = &stream.batches {
                register(local.cancel_handle());
            }
            Ok(stream)
        }))
    }

    /// Executes the query and pulls output batches from the physical plan.
    pub(crate) fn execute_stream(self) -> exn::Result<RecordBatchStream, DataFrameError> {
        let _context = self.ctx.enter_context();
        self.ctx.with_execution_config(None, |config| {
            let (opt, mut memo) = self.ctx.optimize_owned_plan_with_memo(self.plan)?;
            let schema = opt.schema();
            let (physical, catalog) = self
                .ctx
                .plan_optimized_with_sink_and_memo(&opt, None, &mut memo, false)?;
            self.ctx
                .execute_physical_stream(config, physical, schema, catalog)
        })
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl RecordBatchStream {
    pub fn distributed_for_test(
        schema: Schema,
        cancelled: Arc<AtomicBool>,
        deadline: goose_vector::QueryDeadline,
        producer: impl FnOnce(
            goose_exec::engine::RootOutput,
        ) -> exn::Result<ExecutionProfile, DataFrameError>
        + Send
        + 'static,
    ) -> exn::Result<Self, DataFrameError> {
        Self::distributed(schema, cancelled, deadline, producer)
    }
}
