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

pub use crate::engine::*;
pub mod affinity {
    pub use crate::engine::affinity::*;
}
pub mod grouping {
    pub use crate::engine::grouping::*;
    pub mod deferred_keys {
        pub use crate::engine::grouping::deferred_keys::*;
    }
    pub mod dictionary {
        pub use crate::engine::grouping::dictionary::*;
        pub mod encode {
            pub use crate::engine::grouping::dictionary::encode::*;
        }
        pub mod rollup {
            pub use crate::engine::grouping::dictionary::rollup::*;
        }
    }
    pub mod partial {
        pub use crate::engine::grouping::partial::*;
    }
    pub mod sink {
        pub use crate::engine::grouping::sink::*;
    }
    pub mod standard {
        pub use crate::engine::grouping::standard::*;
    }
    pub mod unique_bypass {
        pub use crate::engine::grouping::unique_bypass::*;
    }
}
pub mod pipeline {
    pub use crate::engine::pipeline::sink::PipelineSinkKind;
    pub use crate::engine::pipeline::sink::Rank;
    pub use crate::engine::pipeline::*;

    pub fn run_streaming_pipeline(
        plan: &crate::PhysicalPlan,
        sink_kind: PipelineSinkKind,
        ctx: &crate::ExecutionContext<'_>,
    ) -> exn::Result<crate::engine::steps::PipelineResult, crate::ExecError> {
        crate::engine::pipeline::run_streaming_pipeline(plan, sink_kind, ctx)
    }

    pub fn run_pipeline_with_filters(
        plan: &crate::PhysicalPlan,
        sink_kind: PipelineSinkKind,
        ctx: &crate::ExecutionContext<'_>,
        filters: Vec<goose_vector::RuntimeFilter>,
    ) -> exn::Result<crate::engine::steps::PipelineResult, crate::ExecError> {
        crate::engine::pipeline::run_pipeline_with_filters(plan, sink_kind, ctx, filters)
    }

    pub mod decompose {
        pub use crate::engine::pipeline::decompose::*;

        pub fn enclosing_join_may_filter(node: &crate::PhysicalPlan) -> bool {
            crate::engine::pipeline::decompose::enclosing_join_may_filter(node)
        }

        pub fn decompose_pipeline<'plan>(
            plan: &'plan crate::PhysicalPlan,
            ctx: &crate::ExecutionContext<'_>,
            runtime_filters: Vec<goose_vector::RuntimeFilter>,
        ) -> exn::Result<
            (
                crate::engine::steps::PipelineSource<'plan>,
                Vec<crate::engine::steps::StreamStep>,
            ),
            crate::ExecError,
        > {
            crate::engine::pipeline::decompose::decompose_pipeline(plan, ctx, runtime_filters)
        }
    }
    pub mod join_build {
        pub use crate::engine::pipeline::join_build::*;
    }
    pub mod output {
        pub use crate::engine::pipeline::output::*;
    }
    pub mod scan_timer {
        pub use crate::engine::pipeline::table_scan::INTERVAL_STRIDE;
        pub use crate::engine::pipeline::table_scan::ScanReadTimer;
    }
    pub mod scheduling {
        pub use crate::engine::pipeline::scheduling::*;
    }
    pub mod sink {
        pub use crate::engine::pipeline::sink::*;
    }
    pub mod source {
        pub use crate::engine::pipeline::source::*;

        pub fn owned_whole_files(
            files: &[(&str, u64)],
            ring: &[u64],
            shard: usize,
            shared_cache: bool,
            pool: Option<std::sync::Arc<crate::MemoryPool>>,
        ) -> exn::Result<Option<Vec<bool>>, crate::ExecError> {
            crate::engine::pipeline::source::owned_whole_files(
                files,
                ring,
                shard,
                shared_cache,
                pool,
            )
        }

        pub fn build_scan_source(
            spec: &goose_ir::TableScanSpec,
            steps: &mut Vec<crate::engine::steps::StreamStep>,
            runtime_filters: Vec<goose_vector::RuntimeFilter>,
            cutoff: Option<&std::sync::Arc<crate::operators::sort::TopNCutoff>>,
            ctx: &crate::ExecutionContext<'_>,
        ) -> exn::Result<crate::engine::steps::PipelineSource<'static>, crate::ExecError> {
            crate::engine::pipeline::source::build_scan_source(
                spec,
                steps,
                runtime_filters,
                cutoff,
                ctx,
            )
        }
    }
    pub mod stage {
        pub use crate::engine::pipeline::stage::*;
    }
    pub mod union {
        pub use crate::engine::pipeline::union::*;
    }
}
pub mod pull {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;
    pub fn cancel_handle(cancelled: Arc<AtomicBool>, slot: Arc<PullSlot>) -> StreamCancelHandle {
        StreamCancelHandle {
            cancelled,
            slot: Some(slot),
            resume: None,
        }
    }
    pub fn buffered_stream(
        receiver: mpsc::Receiver<PullItem>,
        producer: crate::engine::result_worker::ResultProducer,
        global: Arc<goose_ir::GlobalContext>,
    ) -> PhysicalPlanStream {
        PhysicalPlanStream {
            source: Some(PullSource::Buffered {
                receiver,
                producer,
                slot: Arc::new(PullSlot::new()),
                resume: None,
            }),
            profile: None,
            cancelled: Arc::default(),
            parent_cancelled: None,
            deadline: goose_vector::QueryDeadline::default(),
            global,
        }
    }

    pub use crate::engine::pull::*;
}
pub mod result_worker {
    pub use crate::engine::result_worker::*;
}
pub mod steps {
    pub use crate::engine::steps::*;
}
pub mod witness {
    pub use crate::engine::witness::*;
}

use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;

use crate::ExecError;
use crate::ExecutionProfileNode;
use crate::PhysicalPlan;
pub fn execute_node(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfileNode), ExecError> {
    crate::engine::execute_node(plan, ctx, sink_summary)
}
pub fn execute_streaming_stage(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    stream: &dyn crate::stage::StageShuffleSink,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    crate::engine::execute_streaming_stage(plan, ctx, stream)
}
