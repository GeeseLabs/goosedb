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

pub(crate) use cluster::Coordinator;
pub(crate) use goose_exec::test_utils::distributed::*;
pub(crate) use goose_ir::ErrorCode;
pub(crate) use slots::worker_capacity;
#[path = "."]
pub(crate) mod cluster {
    pub(crate) use coordinator::Coordinator;
    pub(crate) use coordinator::StageMembership;
    pub(crate) use exchange_stream::StageExchanges;
    pub(crate) use goose_exec::test_utils::distributed::cluster::*;
    pub(crate) use worker::WorkerNode;

    pub(crate) use super::protocol::IncomingExchangeSpec;
    #[path = "."]
    pub(crate) mod aqe {
        pub(crate) use std::collections::HashMap;

        pub(crate) use goose_exec::test_utils::distributed::cluster::aqe::*;

        pub(crate) use super::SHARED_EXCHANGE;
        pub(crate) use super::TcpExecEnv;
        pub(crate) use super::exchange_stream::CompletedExchange;
        pub(crate) use crate::distributed::protocol::IncomingExchangeSpec;
        pub(crate) use crate::distributed::protocol::SkewChunkSlice;
        pub(crate) use crate::operators::hash_agg::HashAggMode;
        pub(crate) use crate::planner::PhysicalPlan;
        #[path = "cluster_aqe_tests.rs"]
        pub(crate) mod tests;
    }
    #[path = "."]
    pub(crate) mod coordinator {
        pub(crate) use std::collections::HashMap;
        pub(crate) use std::sync::Arc;
        pub(crate) use std::sync::atomic::AtomicBool;
        pub(crate) use std::sync::atomic::Ordering;

        pub(crate) use goose_exec::config::ExecutionConfig;
        pub(crate) use goose_exec::config::ExecutionMode;
        pub(crate) use goose_exec::test_utils::distributed::cluster::coordinator::*;
        pub(crate) use goose_ir::ErrorCode;
        pub(crate) use goose_ir::Partitioning;
        pub(crate) use goose_vector::RowVector;
        pub(crate) use local::*;
        pub(crate) use rpc::*;

        pub(crate) use super::SHARED_EXCHANGE;
        pub(crate) use super::exchange_stream::StageExchanges;
        pub(crate) use super::exchange_stream::StageInboxes;
        pub(crate) use crate::engine::ExecutionContext;
        pub(crate) use crate::engine::execute_physical_plan;
        pub(crate) use crate::operators::exchange::partition_batch;
        #[path = "."]
        pub(crate) mod local {
            pub(crate) use goose_exec::test_utils::distributed::cluster::coordinator::local::*;

            pub(crate) use super::*;
            pub(crate) use crate::operators::exchange::CompiledPartitioning;
            #[path = "cluster_coordinator_local_tests.rs"]
            mod tests;
        }
        #[path = "."]
        pub(crate) mod rpc {
            pub(crate) use goose_exec::test_utils::distributed::cluster::coordinator::rpc::*;

            pub(crate) use super::*;
            #[path = "cluster_coordinator_rpc_bucket_count_tests.rs"]
            mod bucket_count_tests;
            #[path = "cluster_coordinator_rpc_wire_compression_tests.rs"]
            mod wire_compression_tests;
        }
        #[path = "cluster_coordinator_layout_property_execution.rs"]
        mod layout_property_execution;
        #[path = "cluster_coordinator_layout_test_workers.rs"]
        mod layout_test_workers;
        #[path = "cluster_coordinator_single_join_tests.rs"]
        mod single_join_tests;
        #[path = "cluster_coordinator_stage_layout_tests.rs"]
        mod stage_layout_tests;
    }
    #[path = "."]
    pub(crate) mod exchange_stream {
        pub(crate) use committed::ChunkSource;
        pub(crate) use committed::CommittedCursor;
        pub(crate) use committed::CommittedInner;
        pub(crate) use committed::CommittedStream;
        pub(crate) use committed::TtffExchangeStream;
        pub(crate) use committed::committed_chunks_for_store;
        pub(crate) use goose_exec::memory_pool::MemoryReservation;
        pub(crate) use goose_exec::test_utils::distributed::cluster::exchange_stream::*;
        #[path = "cluster_exchange_stream_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod join_filter {
        pub(crate) use std::collections::HashMap;
        pub(crate) use std::sync::Arc;

        pub(crate) use goose_exec::test_utils::distributed::cluster::join_filter::*;
        pub(crate) use goose_ir::BinaryOp;
        pub(crate) use goose_ir::DataType;
        pub(crate) use goose_ir::Expr;
        pub(crate) use goose_ir::Partitioning;
        pub(crate) use goose_ir::ScalarValue;
        pub(crate) use goose_ir::TableScanSpec;
        pub(crate) use goose_ir::binary;
        pub(crate) use goose_ir::col_ref;
        pub(crate) use goose_ir::lit;
        pub(crate) use goose_vector::TableSource;

        pub(crate) use crate::distributed::protocol::KeyRange;
        pub(crate) use crate::planner::PhysicalPlan;
        pub(crate) use crate::planner::filter_lineage::probe_columns;
        #[path = "cluster_join_filter_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod scan_credit {
        pub(crate) use std::sync::Arc;
        pub(crate) use std::sync::atomic::Ordering;

        pub(crate) use goose_exec::test_utils::distributed::cluster::scan_credit::*;
        pub(crate) use goose_ir::ErrorCode;

        pub(crate) use super::Coordinator;
        pub(crate) use crate::distributed::protocol::WireMessage;
        #[path = "cluster_scan_credit_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod stacked_witness {
        pub(crate) use goose_ir::BinaryOp;
        pub(crate) use goose_ir::Field;
        pub(crate) use goose_ir::JoinType;
        pub(crate) use goose_ir::Partitioning;
        pub(crate) use goose_ir::Schema;
        pub(crate) use goose_ir::TableScanSpec;
        pub(crate) use goose_ir::binary;
        pub(crate) use goose_ir::col_ref;
        pub(crate) use goose_ir::next_column_id;

        pub(crate) use crate::planner::BuildSide;
        pub(crate) use crate::planner::PhysicalPlan;
        #[path = "cluster_stacked_witness_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod stage_dag {
        pub(crate) use std::collections::HashMap;
        pub(crate) use std::collections::VecDeque;
        pub(crate) use std::sync::atomic::Ordering;

        pub(crate) use goose_exec::test_utils::distributed::cluster::stage_dag::*;
        pub(crate) use goose_ir::Partitioning;

        pub(crate) use super::StageExchanges;
        pub(crate) use super::join_filter::FilterKind;
        pub(crate) use crate::operators::hash_agg::HashAggMode;
        pub(crate) use crate::planner::PhysicalPlan;
        #[path = "cluster_stage_dag_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod stage_layout {
        pub(crate) use std::collections::HashMap;

        pub(crate) use goose_exec::test_utils::distributed::cluster::stage_layout::*;
        pub(crate) use goose_ir::JoinType;
        pub(crate) use goose_ir::Partitioning;

        pub(crate) use super::StageExchanges;
        pub(crate) use crate::operators::hash_agg::HashAggMode;
        pub(crate) use crate::planner::PhysicalPlan as P;
        pub(crate) use crate::planner::properties::Distribution;
        #[path = "cluster_stage_layout_algebra_tests.rs"]
        mod algebra_tests;
        #[path = "cluster_stage_layout_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod stage_recovery {
        pub(crate) use goose_exec::test_utils::distributed::cluster::stage_recovery::*;

        pub(crate) use super::StageMembership;
        pub(crate) use crate::distributed::DistributedError;
        #[path = "cluster_stage_recovery_tests.rs"]
        mod tests;
    }
    #[path = "."]
    pub(crate) mod worker {
        pub(crate) use std::sync::Arc;
        pub(crate) use std::sync::atomic::AtomicBool;

        pub(crate) use goose_exec::config::ExecutionConfig;
        pub(crate) use goose_exec::memory_pool::MemoryPool;
        pub(crate) use goose_exec::test_utils::distributed::cluster::worker::*;

        pub(crate) use crate::distributed::protocol::IncomingExchangeSpec;
        pub(crate) use crate::distributed::slots::worker_capacity;
        pub(crate) use crate::planner::PhysicalPlan;
        #[path = "cluster_worker_tests.rs"]
        mod tests;
    }
    #[path = "cluster_cancellation_tests.rs"]
    mod cancellation_tests;
    #[path = "cluster_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod packed {
    pub(crate) use std::ops::Range;
    pub(crate) use std::sync::Arc;

    pub(crate) use goose_exec::MemoryPool;
    pub(crate) use goose_exec::MemoryReservation;
    pub(crate) use goose_exec::test_utils::distributed::packed::*;
    pub(crate) use goose_vector::ShuffleSegmentId;
    pub(crate) use goose_vector::ShuffleSegmentWriter;
    pub(crate) use goose_vector::ShuffleStore;

    pub(crate) use super::protocol::ChunkRun;
    #[path = "packed_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod protocol {
    pub(crate) use buf::BufReader;
    pub(crate) use buf::BufWriter;
    pub(crate) use goose_exec::test_utils::distributed::protocol::*;
    pub(crate) use plan_codec::decode_expr;
    pub(crate) use plan_codec::decode_physical_plan;
    pub(crate) use plan_codec::decode_profile_node;
    pub(crate) use plan_codec::decode_sink_spec;
    pub(crate) use plan_codec::encode_expr;
    pub(crate) use plan_codec::encode_physical_plan;
    pub(crate) use plan_codec::encode_profile_node;
    pub(crate) use plan_codec::encode_sink_spec;
    pub(crate) use wire::BucketStat;
    pub(crate) use wire::ChunkPayload;
    pub(crate) use wire::ChunkRun;
    pub(crate) use wire::KeyRange;
    pub(crate) use wire::ObjectStoreShuffleSpec;
    pub(crate) use wire::OutgoingExchange;
    pub(crate) use wire::ScanCreditEndpoint;
    pub(crate) use wire::WireMessage;
    #[path = "protocol_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod result_stream {
    pub(crate) use std::io;
    pub(crate) use std::net::TcpStream;
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::atomic::AtomicBool;
    pub(crate) use std::sync::atomic::Ordering;
    pub(crate) use std::time::Duration;

    pub(crate) use goose_exec::MemoryPool;
    pub(crate) use goose_exec::test_utils::distributed::result_stream::*;

    pub(crate) use super::protocol::ChunkPayload;
    pub(crate) use super::protocol::WireMessage;
    pub(crate) use super::transport::read_frame_bounded;
    pub(crate) use super::transport::write_frame;
    pub(crate) use crate::engine::RootOutput;
    #[path = "result_stream_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod shuffle {
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::atomic::AtomicBool;
    pub(crate) use std::sync::atomic::AtomicU64;
    pub(crate) use std::sync::atomic::AtomicUsize;
    pub(crate) use std::sync::atomic::Ordering;

    pub(crate) use goose_exec::error::ExecError;
    pub(crate) use goose_exec::memory_pool::MemoryPool;
    pub(crate) use goose_exec::test_utils::distributed::shuffle::*;
    pub(crate) use goose_ir::Partitioning;
    pub(crate) use goose_vector::RowVector;
    pub(crate) use parking_lot::Mutex;

    pub(crate) use super::DistributedError;
    pub(crate) use super::protocol::BucketStat;
    pub(crate) use super::protocol::OutgoingExchange;
    #[path = "shuffle_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod slots {
    pub(crate) use std::sync::Arc;
    pub(crate) use std::sync::atomic::AtomicBool;
    pub(crate) use std::sync::atomic::Ordering;

    pub(crate) use goose_exec::error::ExecError;
    pub(crate) use goose_exec::test_utils::distributed::slots::*;
    pub(crate) use goose_ir::ErrorCode;
    pub(crate) use goose_ir::TenantTag;
    pub(crate) use goose_vector::QueryDeadline;
    #[path = "slots_tests.rs"]
    mod tests;
}
#[path = "."]
pub(crate) mod transport {
    pub(crate) use client::ConnectionPool;
    pub(crate) use client::RpcAuthScope;
    pub(crate) use client::RpcAuthToken;
    pub(crate) use client::send_data_rpc;
    pub(crate) use client::send_result_stage;
    pub(crate) use client::send_rpc;
    pub(crate) use client::send_rpc_typed;
    pub(crate) use client::send_rpc_typed_in_pool;
    pub(crate) use framing::TimeoutCache;
    pub(crate) use framing::host_cpus;
    pub(crate) use framing::pool_sizes;
    pub(crate) use framing::read_frame;
    pub(crate) use framing::read_frame_bounded;
    pub(crate) use framing::write_frame;
    pub(crate) use goose_exec::test_utils::distributed::transport::*;
    pub(crate) use goose_vector::io_scheduler::InterruptScope;
    pub(crate) use listener::TransferScopes;
    pub(crate) use listener::start_listener;
    pub(crate) use listener::start_listener_with_auth;
    pub(crate) use listener::start_stage_listener;
    #[cfg(unix)]
    #[path = "."]
    pub(crate) mod reactor {

        pub(crate) use goose_exec::test_utils::distributed::transport::reactor::*;
        #[path = "transport_reactor_tests.rs"]
        mod tests;
    }
    #[path = "transport_tests.rs"]
    mod tests;
}
#[path = "fault_matrix.rs"]
mod fault_matrix;
#[path = "tests.rs"]
mod tests;
