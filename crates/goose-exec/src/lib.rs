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

//! Physical planning and vectorized execution for local and distributed queries.
//!
//! Start at [`PhysicalPlanner::plan`] to follow a logical query into a [`PhysicalPlan`].
//! For a plan that already exists, follow its execution mode.
//!
//! - [`engine`] runs a local plan or a worker stage. [`execute_physical_plan`] collects batches and
//!   [`execute_physical_plan_stream`] hands them to a consumer on demand.
//! - [`distributed`] splits a plan at exchanges. [`Coordinator::execute_plan`] schedules the stages
//!   and workers run each stage through the same engine.
//!
//! [`pool`] schedules drivers, [`memory_pool`] accounts for reservations and spill
//! buffers, and [`metrics`] records the execution profile. [`expr_compile`] compiles
//! expressions used by the operators.

pub mod config;
pub mod distributed;
pub mod engine;
pub mod error;
pub mod expr_compile;
pub(crate) mod expr_eval;
pub mod filter_sample;
mod global;
pub mod memory_pool;
pub mod metrics;
pub(crate) mod operators;
pub mod planner;
pub mod pool;
pub(crate) mod primitives;
#[cfg(feature = "test-utils")]
pub mod test_utils;

pub use config::ExecutionConfig;
pub use config::ExecutionMode;
pub use config::FastPath;
pub use config::FastPathSelections;
pub use config::FastPathSet;
pub use config::FastPathSwitches;
pub use config::ShuffleMode;
pub use config::ShuffleWireCompression;
pub use config::SpeculationConfig;
pub use config::StageExecutionMode;
pub use config::WorkerMemoryCeiling;
pub use distributed::Coordinator;
pub use distributed::DispatchEvent;
pub use distributed::DispatchObserver;
pub use distributed::DistributedError;
pub use distributed::WorkerNode;
pub use distributed::WorkerTunnelDispatcher;
pub use engine::ExecutionContext;
pub use engine::LocalStreamContext;
pub use engine::PhysicalPlanStream;
pub use engine::StreamCancelHandle;
pub use engine::execute_physical_plan;
pub use engine::execute_physical_plan_stream;
#[cfg(feature = "test-utils")]
pub use engine::execute_sink_plan;
pub use engine::sink_summary_to_batch;
pub use error::ExecError;
pub use global::ExecGlobalContext;
pub use goose_function::UdfRegistry;
pub use goose_function::udf;
pub use memory_pool::MemoryPool;
pub use memory_pool::MemoryReservation;
pub(crate) use memory_pool::spill_arbiter;
pub(crate) use memory_pool::spill_buffer;
pub use metrics::CardinalityProfile;
pub use metrics::ExecutionProfile;
pub use metrics::ExecutionProfileNode;
pub use metrics::MetricsSnapshot;
pub use metrics::OperatorMetrics;
pub use metrics::ProfileHashAggMode;
pub use metrics::ProfileOperatorKind;
pub use metrics::ProfileRuntimeFilterMeta;
pub use metrics::RemoteStageMemory;
pub use metrics::ScanTiming;
pub use metrics::SpeculationCounters;
pub use metrics::StageExecutionSummary;
pub use metrics::TopNCounters;
pub use metrics::WorkerStageSample;
pub use metrics::flow;
pub use operators::hash_agg::HashAggMode;
#[cfg(feature = "bench-internals")]
pub use operators::hash_agg::bench_support;
pub use planner::CostProfile;
pub use planner::PhysicalPlan;
pub use planner::PhysicalPlanner;
