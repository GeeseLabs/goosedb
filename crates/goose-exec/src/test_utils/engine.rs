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
    pub mod extrema {
        pub use crate::engine::grouping::extrema::*;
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
    pub mod unique {
        pub use crate::engine::grouping::unique::*;
    }
}
pub mod pipeline {
    pub use crate::engine::pipeline::*;
    pub mod decompose {
        pub use crate::engine::pipeline::decompose::*;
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
    stream: &crate::distributed::shuffle::StreamingShuffle<'_>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    crate::engine::execute_streaming_stage(plan, ctx, stream)
}
pub use crate::operators::witness_groups::NotEqState;
