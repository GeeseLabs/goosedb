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

use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::test_utils::ext::*;

use super::*;

#[test]
fn explicit_stage_can_borrow_above_half_but_siblings_share_the_ceiling() {
    const MIB: usize = 1 << 20;
    let host = goose_ir::GlobalContext::isolated()
        .parallelism(8)
        .cgroup_memory_limit_bytes(Some(128 * MIB))
        .build();
    let _host = host.enter();
    let config = ExecutionConfig::default().with_memory_limit_bytes(Some(104 * MIB));
    let worker = WorkerNode::start("127.0.0.1:0", config).unwrap();
    assert_eq!(worker.memory_limits(), (104 * MIB, 52 * MIB, 104 * MIB));
    assert_eq!(worker_capacity(8, Some(104 * MIB)), 1);
    let first = worker.state().stage_pool(Some(200 * MIB as u64));
    let second = worker.state().stage_pool(Some(16 * MIB as u64));
    assert_eq!(first.limit_bytes(), 104 * MIB);
    assert_eq!(second.limit_bytes(), 16 * MIB);
    first.try_reserve(96 * MIB, "first").unwrap();
    assert!(second.try_reserve(9 * MIB, "second").is_err());
    drop(first);
    second.try_reserve(16 * MIB, "second").unwrap();
    drop(second);
    assert_eq!(worker.state().memory.reserved_bytes(), 0);
    let config = ExecutionConfig::default().with_memory_limit_bytes(Some(256 * MIB));
    let capped = WorkerNode::start("127.0.0.1:0", config).unwrap();
    assert_eq!(capped.memory_limits().0, 128 * MIB);
    assert_eq!(capped.memory_limits().2, 128 * MIB);

    // Default worker (memory_limit_bytes = None) enforces an 80% shared root pool while
    // keeping full slot concurrency (never collapsed to 1) and un-clamped ContainerMemory.
    let expected_80 = (128 * MIB) / 100 * 80 + (128 * MIB) % 100 * 80 / 100;
    let default_worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    assert_eq!(default_worker.memory_limits().0, expected_80);
    assert!(worker_capacity(8, None) > 1);
    let pool = goose_exec::MemoryPool::new(expected_80);
    assert_eq!(pool.limit_bytes(), expected_80);
}

#[test]
fn join_reclaim_uses_sealed_build_bucket_share() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Schema;
    use goose_ir::col;

    use crate::distributed::protocol::ChunkRun;
    let source = |id, name: &str, filtered| PhysicalPlan::ExchangeSource {
        exchange_id: id,
        estimated_base_rows: Some(1200),
        has_filter_or_reduction: filtered,
        schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
    };
    let join = |filtered| {
        let left = source(1, "a", false);
        let right = source(2, "b", filtered);
        PhysicalPlan::HashJoin {
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(col("a"), col("b"))],
            build_side: crate::planner::BuildSide::Right,
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
        }
    };
    let mut inputs = [IncomingExchangeSpec {
        exchange_id: 2,
        total_buckets: 4,
        assigned_buckets: vec![1],
        is_broadcast: false,
        skew_slices: vec![],
        producer_addrs: vec![],
        committed: vec![ChunkRun {
            attempt: 3,
            fragment: 0,
            bucket: 1,
            count: 1,
        }],
        pull_directory: None,
        pipelined: false,
        membership_facts: None,
    }];
    let expected = |n| crate::operators::hash_join::estimated_replay_join_bytes(n, 8).unwrap();
    assert_eq!(join_working_set(&join(false), &inputs), expected(300));
    assert_eq!(join_working_set(&join(true), &inputs), 0);
    inputs[0].is_broadcast = true;
    assert_eq!(join_working_set(&join(false), &inputs), expected(1200));
    inputs[0].committed.clear();
    assert_eq!(join_working_set(&join(false), &inputs), 0);
}

#[test]
fn shuffle_only_reduces_the_part_competing_with_operators() {
    assert_eq!(shuffle_overlap(128, 80, 16, 48), 0);
    assert_eq!(shuffle_overlap(128, 80, 16, 56), 8);
    assert_eq!(shuffle_overlap(80, 80, 16, 64), 32);
    assert_eq!(shuffle_overlap(80, 80, 80, 64), 0);
    // The deduction stops at 50 even though the shuffle holds 60.
    assert_eq!(shuffle_overlap(104, 104, 4, 60), 50);
    assert_eq!(replay_spill_target(104, 104, 60, 100, 70), 30);
    assert_eq!(replay_spill_target(112, 104, 60, 100, 70), 22);
    assert_eq!(replay_spill_target(140, 104, 60, 100, 70), 0);
    assert_eq!(replay_spill_target(104, 104, 60, 100, 101), 0);
}

#[test]
fn idle_stages_borrow_capacity_and_siblings_share_one_worker_limit() {
    const MIB: usize = 1 << 20;
    let host = goose_ir::GlobalContext::isolated()
        .parallelism(8)
        .cgroup_memory_limit_bytes(Some(80 * MIB))
        .build();
    let _host = host.enter();
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let first = worker.state().stage_pool(None);
    let second = worker.state().stage_pool(Some((32 * MIB) as u64));
    assert_eq!(first.limit_bytes(), 64 * MIB);
    assert_eq!(second.limit_bytes(), 32 * MIB);
    first.try_reserve(48 * MIB, "first").unwrap();
    assert_eq!(second.available_bytes(), 16 * MIB);
    assert!(second.try_reserve(24 * MIB, "second").is_err());
    assert_eq!(second.reserved_bytes(), 0);
    assert_eq!(worker.state().memory.reserved_bytes(), 48 * MIB);
    drop(first);
    second.try_reserve(24 * MIB, "second").unwrap();
    assert!(second.try_reserve(9 * MIB, "second").is_err());
    drop(second);
    assert_eq!(worker.state().memory.reserved_bytes(), 0);
}

#[test]
fn stages_of_one_job_share_a_spill_arbiter_down_to_each_execution() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    worker.state().inbox.open(1);
    worker.state().inbox.open(2);
    let producer = worker.state().job_stage_pool(1, None);
    let consumer = worker.state().job_stage_pool(1, Some(1 << 20));
    let other = worker.state().job_stage_pool(2, None);
    let execution = MemoryPool::for_execution(Some(&consumer.child(1 << 19)), None);
    assert!(Arc::ptr_eq(
        producer.spill_arbiter_ref(),
        consumer.spill_arbiter_ref()
    ));
    assert!(Arc::ptr_eq(
        execution.spill_arbiter_ref(),
        producer.spill_arbiter_ref()
    ));
    assert!(!Arc::ptr_eq(
        other.spill_arbiter_ref(),
        producer.spill_arbiter_ref()
    ));
    assert_eq!(execution.limit_bytes(), 1 << 19);
    worker.state().inbox.clear(1).unwrap();
    worker.state().inbox.open(1);
    let reopened = worker.state().job_stage_pool(1, None);
    assert!(!Arc::ptr_eq(
        reopened.spill_arbiter_ref(),
        producer.spill_arbiter_ref()
    ));
}

#[test]
fn shuffle_pool_scales_with_stage_memory_limit_and_honors_explicit_inbox_limit() {
    const MIB: usize = 1 << 20;
    let host = goose_ir::GlobalContext::isolated()
        .parallelism(4)
        .cgroup_memory_limit_bytes(Some(16 * 1024 * MIB))
        .build();
    let _host = host.enter();
    // Shuffle pool scales to half the explicit stage memory limit (25% hot retention) while
    // keeping the worker root at the host budget so concurrent pipelined stages retain full
    // decode headroom.
    let cfg = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
    let worker = WorkerNode::start("127.0.0.1:0", cfg).unwrap();
    let (root, shuffle, stage) = worker.memory_limits();
    let expected_root = (16 * 1024 * MIB) / 100 * 80 + (16 * 1024 * MIB) % 100 * 80 / 100;
    assert_eq!(root, expected_root);
    assert_eq!(stage, 6 * 1024 * MIB);
    assert_eq!(shuffle, 3 * 1024 * MIB);
    let cancelled = Arc::new(AtomicBool::new(false));
    let writer = worker
        .state()
        .partition_store
        .begin_attempt(7, 1, 0, 1, None, cancelled)
        .unwrap();
    writer.append_wire(0, Arc::new(vec![0u8; 4 * MIB])).unwrap();
    writer.seal().unwrap();
    assert_eq!(worker.state().partition_store.job_hot_bytes(7), 4 * MIB);
    worker.state().partition_store.clear_job(7);
    assert_eq!(worker.state().partition_store.job_hot_bytes(7), 0);

    // Explicit non-default worker_inbox_limit_bytes below half the stage limit is preserved.
    let mut custom = ExecutionConfig::default().with_memory_limit_bytes(Some(6 * 1024 * MIB));
    custom.worker_inbox_limit_bytes = 256 * MIB;
    let worker2 = WorkerNode::start("127.0.0.1:0", custom).unwrap();
    let (_, shuffle2, stage2) = worker2.memory_limits();
    assert_eq!(stage2, 6 * 1024 * MIB);
    assert_eq!(shuffle2, 256 * MIB);
}
