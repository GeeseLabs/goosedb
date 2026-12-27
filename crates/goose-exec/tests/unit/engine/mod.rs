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

pub(crate) use std::collections::HashMap;
pub(crate) use std::sync::Arc;

pub(crate) use goose_exec::config::ExecutionConfig;
pub(crate) use goose_exec::memory_pool::MemoryPool;
pub(crate) use goose_exec::memory_pool::MemoryReservation;
pub(crate) use goose_exec::metrics::OperatorMetrics;
pub(crate) use goose_exec::test_utils::engine::*;
pub(crate) use goose_ir::DataType;
pub(crate) use goose_ir::JoinType;
pub(crate) use goose_ir::ScalarValue;
pub(crate) use goose_ir::Schema;
pub(crate) use goose_vector::RowVector;
pub(crate) use goose_vector::TableSource;
pub(crate) use pipeline::PipelineSinkKind;
pub(crate) use pipeline::run_streaming_pipeline;
pub(crate) use pull::RootOutput;
pub(crate) use steps::GlobalSinkResult;

pub(crate) use crate::planner::PhysicalPlan;
#[path = "."]
pub(crate) mod affinity {
    pub(crate) use goose_exec::test_utils::engine::affinity::*;
    #[path = "affinity_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod grouping {
    pub(crate) use goose_exec::metrics::ExecutionProfileNode;
    pub(crate) use goose_exec::test_utils::engine::grouping::*;
    pub(crate) use goose_ir::Expr;
    pub(crate) use goose_ir::ScalarValue;
    pub(crate) use goose_ir::Schema;

    pub(crate) use super::ExecutionContext;
    pub(crate) use super::pipeline::PipelineSinkKind;
    pub(crate) use super::pipeline::run_decomposed_pipeline;
    pub(crate) use super::steps::GlobalSinkResult;
    pub(crate) use super::steps::PipelineSource;
    pub(crate) use super::steps::StreamStep;
    pub(crate) use crate::operators::hash_agg::HashAggMode;
    pub(crate) use crate::planner::PhysicalPlan;
    pub(crate) use crate::spill_buffer::BatchStream;
    #[path = "."]
    pub(crate) mod dictionary {
        pub(crate) use std::sync::Arc;

        pub(crate) use encode::EncodedColumn;
        pub(crate) use encode::encode;
        pub(crate) use encode::encode_with_drivers;
        pub(crate) use goose_exec::metrics::OperatorMetrics;
        pub(crate) use goose_exec::test_utils::engine::grouping::dictionary::*;
        pub(crate) use goose_ir::DataType;
        pub(crate) use goose_ir::JoinType;
        pub(crate) use goose_vector::Vector;
        pub(crate) use rollup::drain_and_unify_rollup_input;

        pub(crate) use super::*;
        #[path = "grouping_dictionary_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod partial {
        pub(crate) use std::sync::Arc;

        pub(crate) use goose_exec::memory_pool::MemoryReservation;
        pub(crate) use goose_exec::metrics::OperatorMetrics;
        pub(crate) use goose_exec::test_utils::engine::grouping::partial::*;
        pub(crate) use goose_ir::Schema;
        pub(crate) use goose_vector::RowVector;
        pub(crate) use goose_vector::ScanMorsels;

        pub(crate) use crate::engine::ExecutionContext;
        pub(crate) use crate::engine::pull::PhysicalPullSink;
        pub(crate) use crate::engine::steps::PipelineSource;
        pub(crate) use crate::engine::steps::StreamStep;
        pub(crate) use crate::operators::hash_agg::HashAggExec;
        pub(crate) use crate::operators::hash_agg::HashAggMode;
        #[path = "grouping_partial_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod sink {
        pub(crate) use std::sync::Arc;

        pub(crate) use goose_exec::error::ExecError;
        pub(crate) use goose_exec::memory_pool::MemoryPool;
        pub(crate) use goose_exec::memory_pool::MemoryReservation;
        pub(crate) use goose_exec::test_utils::engine::grouping::sink::*;
        pub(crate) use goose_exec::test_utils::spill_arbiter::SpillWork;
        pub(crate) use goose_ir::ErrorCode;
        pub(crate) use goose_vector::RowVector;

        pub(crate) use crate::operators::hash_agg::HashAggExec;
        pub(crate) use crate::operators::hash_agg::spill::AggSpillCoordinator;
        #[path = "grouping_sink_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod unique {
        pub(crate) use goose_exec::metrics::OperatorMetrics;
        pub(crate) use goose_exec::test_utils::engine::grouping::unique::*;
        pub(crate) use goose_ir::DataType;
        pub(crate) use goose_ir::JoinType;
        pub(crate) use goose_vector::Vector;

        pub(crate) use super::*;
        pub(crate) use crate::operators::hash_agg::HashAggExec;
        #[path = "grouping_unique_tests.rs"]
        mod tests;
    }
    #[path = "grouping_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod pipeline {
    pub(crate) use goose_exec::test_utils::engine::pipeline::*;
    pub(crate) use stage::run_decomposed_pipeline;

    pub(crate) use super::ExecutionContext;
    #[path = "."]
    pub(crate) mod join_build {
        pub(crate) use std::sync::Arc;

        pub(crate) use goose_exec::metrics::OperatorMetrics;
        pub(crate) use goose_exec::test_utils::engine::pipeline::join_build::*;
        pub(crate) use goose_ir::Schema;
        pub(crate) use goose_vector::RowVector;

        pub(crate) use crate::operators::hash_join::spill::GraceBuildCollector;
        pub(crate) use crate::operators::hash_join::spill::GraceBuildOutcome;
        #[path = "pipeline_join_build_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod output {
        pub(crate) use std::sync::atomic::AtomicBool;
        pub(crate) use std::sync::atomic::Ordering;

        pub(crate) use goose_exec::error::ExecError;
        pub(crate) use goose_exec::test_utils::engine::pipeline::output::*;
        pub(crate) use goose_exec::test_utils::pool::credit;
        pub(crate) use goose_ir::GlobalContext;
        pub(crate) use parking_lot::Mutex;
        #[path = "pipeline_output_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod scan_timer {
        pub(crate) use goose_exec::test_utils::engine::pipeline::scan_timer::*;
        pub(crate) use goose_ir::GlobalContext;

        pub(crate) use crate::engine::ProfileStart;
        #[path = "pipeline_scan_timer_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod scheduling {
        pub(crate) use std::sync::Arc;

        pub(crate) use goose_exec::metrics::OperatorMetrics;
        pub(crate) use goose_exec::test_utils::engine::pipeline::scheduling::*;

        pub(crate) use super::PipelineSinkKind;
        pub(crate) use crate::engine::steps::DriverSink;
        #[path = "pipeline_scheduling_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod source {
        pub(crate) use goose_exec::test_utils::engine::pipeline::source::*;
        #[path = "pipeline_source_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod union {
        pub(crate) use std::sync::atomic::Ordering;

        pub(crate) use goose_exec::error::ExecError;
        pub(crate) use goose_exec::metrics::ExecutionProfileNode;
        pub(crate) use goose_exec::pool::MorselThreadPool;
        pub(crate) use goose_exec::test_utils::engine::pipeline::union::*;
        pub(crate) use goose_ir::DataType;
        pub(crate) use goose_ir::JoinType;
        pub(crate) use goose_ir::Schema;
        pub(crate) use parking_lot::Mutex;

        pub(crate) use super::ExecutionContext;
        pub(crate) use crate::planner::PhysicalPlan;
        #[path = "pipeline_union_tests.rs"]
        mod tests;
    }
    #[path = "pipeline_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod pull {
    pub(crate) use std::collections::HashMap;
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::atomic::AtomicBool;
    pub(crate) use std::sync::atomic::Ordering;
    pub(crate) use std::sync::mpsc;

    pub(crate) use goose_exec::ExecutionConfig;
    pub(crate) use goose_exec::memory_pool::MemoryPool;
    pub(crate) use goose_exec::test_utils::engine::pull::*;
    pub(crate) use goose_ir::GlobalContext;
    pub(crate) use goose_ir::Schema;
    pub(crate) use goose_vector::QueryDeadline;
    pub(crate) use goose_vector::RowVector;
    pub(crate) use goose_vector::TableSource;

    pub(crate) use super::ExecutionContext;
    pub(crate) use super::PhysicalPlan;
    pub(crate) use super::result_worker::ResultWorkers;
    #[path = "pull_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod result_worker {
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::mpsc;
    pub(crate) use std::thread;

    pub(crate) use goose_exec::test_utils::engine::result_worker::*;
    #[path = "result_worker_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod witness {

    pub(crate) use goose_exec::test_utils::engine::witness::*;

    pub(crate) use super::*;
    pub(crate) use crate::operators::witness::CandidateIndex;
    pub(crate) use crate::operators::witness::Extrema;
    pub(crate) use crate::operators::witness::WitnessGroups;
    pub(crate) use crate::operators::witness::repeated_probes_favor_exact;
    #[path = "witness_tests.rs"]
    mod tests;
}
