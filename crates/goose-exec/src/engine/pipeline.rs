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

//! Morsel-driven pipeline execution: decompose a physical plan into a source and
//! streaming steps, then run per-driver sinks over it.
//!
//! - [`decompose`] splits a plan at its pipeline breakers and builds join tables.
//! - [`join_build`] and [`join_filters`] build hash joins and the runtime filters they publish.
//! - [`source`] turns scans, unions, and materialized children into a `PipelineSource`.
//! - [`stage`] runs a decomposed pipeline; [`driver_source`] and [`table_scan`] drive its sources.
//! - [`sink`] builds per-driver sinks and merges them; [`scheduling`] runs the driver tasks.

mod copartitioned_join;
pub(super) mod cross_fanout;
pub(crate) mod decompose;
mod driver_source;
pub(crate) mod join_build;
mod join_filters;
pub(crate) mod output;
pub(crate) mod scan_timer;
pub(crate) mod scheduling;
pub(crate) mod sink;
pub(crate) mod source;
pub(crate) mod stage;
mod table_scan;

pub(crate) mod union;

use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_vector::RuntimeFilter;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use parking_lot::Mutex;

pub(super) use self::copartitioned_join::CoPartitionedJoinSource;
pub(in crate::engine) use self::cross_fanout::CrossJoinFanout;
use self::decompose::decompose_for_sink;
pub(super) use self::decompose::decompose_pipeline;
pub(super) use self::join_build::join_materialized_probe;
pub(super) use self::join_filters::UnionSemiFilterSpec;
pub(super) use self::sink::topn_state;
pub(super) use self::source::ScanTopN;
pub(super) use self::stage::run_decomposed_pipeline;
#[cfg(feature = "test-utils")]
pub(crate) use self::table_scan::compute_scan_headroom_and_rows;
#[cfg(feature = "test-utils")]
pub(crate) use self::table_scan::compute_scan_slot_bytes;
pub(super) use self::union::execute_filtered_union;
use super::ExecutionContext;
use super::grouping::partial::PartialSink;
use super::pull::PhysicalPullSink;
use super::steps::ForwardBatch;
use super::steps::PipelineResult;
use crate::distributed::shuffle::StreamingShuffle;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::operators::hash_join::spill::GraceBuildCollector;
use crate::operators::hash_join::spill::GracePartitionWriters;
use crate::operators::project::ProjectOp;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::TopNCutoff;
use crate::planner::PhysicalPlan;

/// A global TopN consuming a pipeline: the rows it keeps, their order, and the primary-key
/// cutoff its drivers share with the pipeline's scan.
#[derive(Clone, Copy)]
pub struct Rank<'a> {
    pub(super) fetch: usize,
    pub(super) order: &'a [SortExpr],
    pub(super) cutoff: Option<&'a Arc<TopNCutoff>>,
}

#[derive(Clone)]
pub enum PipelineSinkKind<'a> {
    Branch {
        push: &'a ForwardBatch<'a>,
        target: &'a PipelineSinkKind<'a>,
        done: &'a (dyn Fn() -> bool + Sync),
        flush: &'a (dyn Fn() -> exn::Result<(), ExecError> + Sync),
        ordered: bool,
    },

    Stream(&'a StreamingShuffle<'a>),
    Pull(&'a PhysicalPullSink),
    GracePull(&'a PhysicalPullSink),
    Witness(&'a super::witness::CandidateIndex),
    Collect,
    SpillBoundary,
    WindowInput(
        Arc<OperatorMetrics>,
        Option<crate::operators::window::RankPrefix>,
    ),
    HashAgg(Arc<HashAggExec>, Option<Arc<AggSpillCoordinator>>),
    FusedPrimitives(
        Arc<crate::primitives::pipeline::FusedAggPlan>,
        Option<Arc<AggSpillCoordinator>>,
    ),
    HashAggStreamingPartial(Arc<HashAggExec>, PartialSink<'a>),
    TopN(
        usize,
        Arc<Schema>,
        Arc<SortPrograms>,
        Arc<OperatorMetrics>,
        Option<Arc<TopNCutoff>>,
    ),
    Sort(Arc<Schema>, Arc<SortPrograms>, Arc<OperatorMetrics>),
    SetInput(
        crate::operators::distinct::SetResources,
        Option<Arc<ProjectOp>>,
    ),
    GraceBuild(Arc<GraceBuildCollector>),
    GracePartition(Arc<GracePartitionWriters>),
    TableSink {
        runtime: Arc<dyn SinkRuntime>,
        spec: Arc<SinkSpec>,
        input_schema: Arc<Schema>,
        staging_dir: PathBuf,
        worker_id: usize,
        shared_writer: Option<Arc<Mutex<Box<dyn SinkDriverWriter>>>>,
        metrics: Arc<OperatorMetrics>,
    },
}

impl PipelineSinkKind<'_> {
    fn branch_done(&self) -> bool {
        matches!(self, Self::Branch {done, ..} if done())
    }

    fn branch_ordered(&self) -> bool {
        match self {
            Self::Branch { ordered: true, .. } => true,
            Self::Branch { target, .. } => target.branch_ordered(),
            _ => false,
        }
    }

    fn target(&self) -> &Self {
        match self {
            Self::Branch { target, .. } => target.target(),
            _ => self,
        }
    }

    fn supports_parallel_unmatched(&self) -> bool {
        match self.target() {
            Self::HashAgg(exec, _) | Self::HashAggStreamingPartial(exec, _) => exec
                .agg_specs
                .iter()
                .all(|spec| spec.capabilities().radix_stage_final),
            Self::FusedPrimitives(plan, _) => plan
                .agg_exec
                .agg_specs
                .iter()
                .all(|spec| spec.capabilities().radix_stage_final),
            Self::Collect
            | Self::SpillBoundary
            | Self::WindowInput(..)
            | Self::SetInput(..)
            | Self::Sort(..)
            | Self::TopN(..)
            | Self::Witness(..)
            | Self::GraceBuild(..)
            | Self::GracePartition(..) => true,
            _ => false,
        }
    }

    fn can_flush_memory(&self) -> bool {
        matches!(
            self.target(),
            Self::HashAggStreamingPartial(..)
                | Self::HashAgg(_, Some(_))
                | Self::FusedPrimitives(_, Some(_))
        )
    }
}

pub(super) fn plan_is_simple_single_stage(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. } => true,
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Limit { input, .. } => plan_is_simple_single_stage(input),
        _ => false,
    }
}

pub fn run_streaming_pipeline(
    plan: &PhysicalPlan,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineResult, ExecError> {
    run_pipeline_with_filters(plan, sink_kind, ctx, vec![])
}

pub fn run_pipeline_with_filters(
    plan: &PhysicalPlan,
    sink_kind: PipelineSinkKind,
    ctx: &ExecutionContext<'_>,
    filters: Vec<RuntimeFilter>,
) -> exn::Result<PipelineResult, ExecError> {
    let rank = match &sink_kind {
        PipelineSinkKind::TopN(fetch, _, order, _, cutoff) => Some(Rank {
            fetch: *fetch,
            order: order.exprs.as_slice(),
            cutoff: cutoff.as_ref(),
        }),
        _ => None,
    };
    let (source, steps) = decompose_for_sink(
        plan,
        ctx,
        filters,
        rank,
        matches!(sink_kind, PipelineSinkKind::TableSink { .. }),
    )?;
    // When multi-driver gating declines `SortMergeJoin` and keeps a parallel `HashJoinProbe` or
    // `CandidateJoin`, the pipeline must NOT lock to `ordered = true` (`drivers = 1`).
    let has_unordered_join_probe = steps.iter().any(|s| {
        matches!(
            s,
            super::steps::StreamStep::HashJoinProbe { .. }
                | super::steps::StreamStep::CandidateJoin(_)
        )
    });
    let ordered = !has_unordered_join_probe
        && plan.produces_ordered_rows()
        && matches!(
            sink_kind,
            PipelineSinkKind::Collect
                | PipelineSinkKind::TableSink { .. }
                | PipelineSinkKind::Branch { .. }
                | PipelineSinkKind::Pull(_)
                | PipelineSinkKind::WindowInput(..)
        );
    run_decomposed_pipeline(source, steps, ordered, sink_kind, ctx)
}
