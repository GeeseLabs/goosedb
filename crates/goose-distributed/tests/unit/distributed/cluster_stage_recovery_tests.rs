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

use goose_exec::ExecutionConfig;

use super::StageMembership;
use super::StageRoster;
use crate::distributed::cluster::WorkerNode;

#[test]
fn replacement_disconnect_preserves_the_latest_worker_write_failure() {
    use super::DistributedError;
    use super::FragmentFailures;

    let mut failures = FragmentFailures::default();
    for time in [1, 2] {
        let error = DistributedError::transport(format!(
            "OpenDAL write shuffle segment failed for 's3://b/seg': HTTP 500 rejected at {time}"
        ))
        .with_context(goose_ir::ErrorContext {
            worker_id: Some("writer".into()),
            ..Default::default()
        });
        assert!(failures.record(error, true));
    }
    assert!(!failures.record(DistributedError::transport("connection lost"), true));
    assert_eq!(
        failures.take().unwrap().message,
        "OpenDAL write shuffle segment failed for 's3://b/seg': HTTP 500 rejected at 2"
    );
}

#[test]
fn stalled_admission_does_not_block_cancellation_or_install_a_stale_generation() {
    use std::net::TcpListener;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use crate::distributed::protocol::WireMessage;
    use crate::distributed::transport::read_frame;
    use crate::distributed::transport::write_frame;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let generation = AtomicU64::new(1);
    let discover = || {
        vec![(
            addr.clone(),
            generation.load(Ordering::Acquire),
            addr.clone(),
        )]
    };
    let roster = StageRoster::new(
        &[],
        Some(StageMembership {
            capacity: 1,
            discover: &discover,
        }),
    );
    std::thread::scope(|scope| {
        let admission = scope.spawn(|| roster.workers(1, None));
        let (mut conn, _) = listener.accept().unwrap();
        assert!(matches!(
            read_frame(&mut conn).unwrap(),
            WireMessage::OpenJob { .. }
        ));
        assert!(
            roster
                .members
                .try_lock_for(Duration::from_secs(1))
                .is_some()
        );
        assert!(roster.opened().is_empty());
        generation.store(2, Ordering::Release);
        write_frame(&mut conn, &WireMessage::Ack).unwrap();
        assert!(admission.join().unwrap().is_err());
        assert!(roster.members.lock().instances.is_empty());
    });
}

#[test]
fn health_check_contacts_every_member_before_waiting_for_replies() {
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::time::Duration;

    use crate::distributed::protocol::WireMessage;
    use crate::distributed::transport::read_frame;
    use crate::distributed::transport::write_frame;

    let sockets = [(); 3].map(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let addrs = sockets
        .each_ref()
        .map(|s| s.local_addr().unwrap().to_string());
    let roster = StageRoster::new(&addrs, None);
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        for (index, socket) in sockets.into_iter().enumerate() {
            let tx = tx.clone();
            scope.spawn(move || {
                let (mut conn, _) = socket.accept().unwrap();
                assert!(matches!(
                    read_frame(&mut conn).unwrap(),
                    WireMessage::Ping { .. }
                ));
                tx.send((index, conn)).unwrap();
            });
        }
        scope.spawn(|| roster.check_members());
        // Hold all replies until all three pings arrive. Closing the last
        // connection represents a peer lost while the probe is in flight.
        let replies: Vec<_> = (0..3)
            .map(|_| rx.recv_timeout(Duration::from_secs(3)).unwrap())
            .collect();
        scope.spawn(|| roster.check_members());
        let deadline = fastant::Instant::now() + Duration::from_secs(3);
        while roster.health_check.lock().strong_count() != 2 {
            assert!(
                fastant::Instant::now() < deadline,
                "second check did not join the first"
            );
            std::thread::yield_now();
        }
        for (index, mut conn) in replies {
            if index < 2 {
                write_frame(
                    &mut conn,
                    &WireMessage::Pong {
                        instance_id: 1,
                        cpu_cores: 1,
                        slot_capacity: 1,
                        active_tasks: 0,
                    },
                )
                .unwrap();
            }
        }
    });
    assert_eq!(roster.workers(1, None).unwrap(), addrs[..2]);
}

#[test]
fn frozen_interactive_roster_uses_registered_cache_ids_without_adding_workers() {
    let initial = vec!["first:10".to_string(), "second:20".to_string()];
    let candidates = || {
        vec![
            ("spare:30".into(), 3, "extra".into()),
            (initial[1].clone(), 2, "b".into()),
            (initial[0].clone(), 1, "a".into()),
        ]
    };
    let membership = StageMembership {
        capacity: 2,
        discover: &candidates,
    };
    let roster = StageRoster::new(&initial, None);
    roster.freeze_identities(membership).unwrap();
    assert_eq!(roster.workers(1, None).unwrap(), initial);
    assert_eq!(
        &*roster.affinity_ring(&initial),
        &[
            crate::engine::affinity::path_hash("a"),
            crate::engine::affinity::path_hash("b")
        ]
    );
    assert!(!roster.discovers_members());
}

fn root_pair() -> crate::planner::PhysicalPlan {
    crate::planner::PhysicalPlan::Exchange {
        input: Box::new(crate::planner::PhysicalPlan::Values {
            schema: goose_ir::Schema::new(vec![goose_ir::Field::new(
                "x",
                goose_ir::DataType::Int64,
                false,
            )]),
            rows: vec![vec![goose_ir::ScalarValue::Int64(17)]],
        }),
        partitioning: goose_ir::Partitioning::Single,
    }
}

fn interior_pair() -> crate::planner::PhysicalPlan {
    use crate::planner::PhysicalPlan;
    // The root UNION cannot form a live pair. This Sort consumes the inner
    // exchange fully and commits its result to the outer exchange.
    let input = root_pair();
    let schema = input.schema();
    let sorted = PhysicalPlan::Sort {
        input: Box::new(input),
        exprs: vec![goose_ir::SortExpr::new(goose_ir::col("x"), true, false)],
    };
    PhysicalPlan::Union {
        inputs: vec![
            PhysicalPlan::Exchange {
                input: Box::new(sorted),
                partitioning: goose_ir::Partitioning::Single,
            },
            PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: schema.clone(),
            },
        ],
        schema,
    }
}

#[test]
fn auto_root_pair_does_not_restart_after_output() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let workers: [_; 2] = std::array::from_fn(|_| {
        WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap()
    });
    let addrs = workers.each_ref().map(|w| w.addr());
    let candidates = || {
        workers
            .iter()
            .map(|w| (w.addr(), w.instance_id(), w.addr()))
            .collect()
    };
    let config =
        ExecutionConfig::default().with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: addrs.to_vec(),
        });
    let calls = Arc::new(AtomicUsize::default());
    let count = calls.clone();
    let output: crate::engine::RootOutput = Arc::new(move |batch| {
        assert_eq!(batch.get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
        count.fetch_add(1, Ordering::Relaxed);
        Err(goose_exec::ExecError::new(goose_ir::ErrorCode::Transport, "output failed").into())
    });
    for plan in [root_pair(), interior_pair()] {
        let before = calls.load(Ordering::Relaxed);
        let err = goose_distributed::Coordinator::default()
            .execute_plan_with_options(
                &plan,
                &config,
                &Default::default(),
                goose_distributed::cluster::ExecuteOptions {
                    membership: Some(StageMembership {
                        capacity: 2,
                        discover: &candidates,
                    }),
                    output: Some(&output),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Transport);
        assert_eq!(calls.load(Ordering::Relaxed), before + 1);
    }
}

#[test]
fn auto_root_pair_restarts_on_survivor_before_output() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use crate::distributed::protocol::WireMessage;
    let budget = goose_vector::ScanByteBudget::tracked_for_host(
        goose_ir::GlobalContext::current(),
        Some(100),
    );
    budget.charge(3).unwrap();
    let first = Arc::new(AtomicU64::new(0));
    let lost = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let failed = socket.local_addr().unwrap().to_string();
    let listener =
        crate::distributed::transport::start_listener(socket, shutdown.clone(), false, {
            let budget = budget.clone();
            let first = first.clone();
            let lost = lost.clone();
            move |message| match message {
                WireMessage::OpenJob { job_id, .. } => {
                    first.store(job_id, Ordering::Relaxed);
                    WireMessage::Ack
                }
                WireMessage::PreparePipelineStage { reserve: true, .. } => {
                    budget.charge(7).unwrap();
                    lost.store(true, Ordering::Release);
                    WireMessage::Error {
                        code: goose_ir::ErrorCode::Transport,
                        message: "producer lost".into(),
                        report: None,
                    }
                }
                _ => WireMessage::Ack,
            }
        })
        .unwrap();
    let healthy = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let addrs = vec![failed, healthy.addr()];
    let candidates = || {
        addrs
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != 0 || !lost.load(Ordering::Acquire))
            .map(|(i, addr)| {
                (
                    addr.clone(),
                    if i == 1 { healthy.instance_id() } else { 1 },
                    addr.clone(),
                )
            })
            .collect()
    };
    let cfg =
        ExecutionConfig::default().with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    let missing = crate::planner::PhysicalPlan::Exchange {
        input: Box::new(crate::planner::PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("missing", Default::default()),
        }),
        partitioning: goose_ir::Partitioning::Single,
    };
    let membership = StageMembership {
        capacity: 2,
        discover: &candidates,
    };
    let error = goose_distributed::Coordinator::default()
        .execute_plan_with_stage_membership(
            &missing,
            &cfg,
            &Default::default(),
            None,
            None,
            Some(membership),
        )
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::TableNotFound);
    assert!(
        !lost.load(Ordering::Acquire),
        "preflight must precede seat reservations"
    );
    let _scope = budget.enter();
    for plan in [root_pair(), interior_pair()] {
        lost.store(false, Ordering::Release);
        let (rows, profile) = goose_distributed::Coordinator::default()
            .execute_plan_with_stage_membership(
                &plan,
                &cfg,
                &Default::default(),
                None,
                None,
                Some(membership),
            )
            .unwrap();
        assert!(profile.shuffle.as_ref().unwrap().prior_attempt_missing);
        assert!(lost.load(Ordering::Acquire));
        assert_ne!(
            first.load(Ordering::Relaxed),
            budget.distributed_execution_id().unwrap()
        );
        assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
        assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
        assert_eq!(budget.charged_bytes(), Some(3));
    }

    // Lose one of three workers before the hash producer starts. The surviving
    // pair must consume its new shuffle directly, even with layout checks enabled.
    use crate::operators::hash_agg::HashAggMode;
    use crate::planner::PhysicalPlan;
    let other = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let mut input = root_pair();
    let PhysicalPlan::Exchange { partitioning, .. } = &mut input else {
        unreachable!()
    };
    *partitioning = goose_ir::Partitioning::Hash(vec![goose_ir::col("x")], 3);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        schema: input.schema(),
        input: Box::new(input),
        group_exprs: vec![goose_ir::col("x")],
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
    };
    let mut workers = addrs.clone();
    workers.push(other.addr());
    let cfg = cfg.with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
        worker_addrs: workers,
    });
    lost.store(false, Ordering::Release);
    let (rows, _) = goose_distributed::Coordinator::default()
        .execute_plan_with_stage_membership(
            &plan,
            &cfg,
            &Default::default(),
            None,
            None,
            Some(StageMembership {
                capacity: 3,
                discover: &|| {
                    let mut members = candidates();
                    members.push((other.addr(), other.instance_id(), other.addr()));
                    members
                },
            }),
        )
        .unwrap();
    assert!(lost.load(Ordering::Acquire));
    assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
    shutdown.store(true, Ordering::Release);
    listener.thread().unpark();
    listener.join().unwrap();
}

#[test]
fn loss_of_committed_interior_pair_restarts_whole_unpublished_query_once() {
    use std::sync::OnceLock;

    let workers: [_; 2] = std::array::from_fn(|_| {
        WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(2),
        )
        .unwrap()
    });
    let addrs = workers.each_ref().map(WorkerNode::addr);
    let config =
        ExecutionConfig::default().with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: addrs.to_vec(),
        });
    let budget = goose_vector::ScanByteBudget::tracked_for_host(
        goose_ir::GlobalContext::current(),
        Some(100),
    );
    budget.charge(3).unwrap();
    let _scope = budget.enter();
    let replacement = OnceLock::new();
    let discover = || {
        if replacement.get().is_none()
            && let Some(attempt) = budget
                .fragment_attempts()
                .into_iter()
                .find(|a| a.committed && a.output_chunks > 0)
        {
            replacement.get_or_init(|| {
                budget.charge(9).unwrap();
                (attempt.worker, budget.distributed_execution_id().unwrap())
            });
        }
        workers
            .iter()
            .map(|w| {
                let changed = replacement.get().is_some_and(|(lost, job)| {
                    *lost == w.addr() && Some(*job) == budget.distributed_execution_id()
                });
                (
                    w.addr(),
                    w.instance_id().wrapping_add(u64::from(changed)),
                    w.addr(),
                )
            })
            .collect()
    };
    let (rows, _) = goose_distributed::Coordinator::default()
        .execute_plan_with_stage_membership(
            &interior_pair(),
            &config,
            &Default::default(),
            None,
            None,
            Some(StageMembership {
                capacity: 2,
                discover: &discover,
            }),
        )
        .unwrap();
    let (_, old_job) = replacement
        .get()
        .expect("live pair must publish a retained output");
    assert_ne!(budget.distributed_execution_id(), Some(*old_job));
    assert_eq!(budget.charged_bytes(), Some(3));
    assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
    for worker in &workers {
        assert_eq!(worker.active_tasks(), 0);
    }
}

#[test]
fn pair_repairs_committed_predecessor_before_taking_both_worker_slots() {
    use std::sync::OnceLock;

    use crate::planner::PhysicalPlan;

    let host = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(Some(640 << 20))
        .build();
    let _host = host.enter();
    let limits = ExecutionConfig::default().with_memory_limit_bytes(Some(256 << 20));
    assert_eq!(
        crate::distributed::worker_capacity(limits.num_drivers, limits.memory_limit_bytes),
        2
    );
    let workers: [_; 2] =
        std::array::from_fn(|_| WorkerNode::start("127.0.0.1:0", limits.clone()).unwrap());
    let mut config = limits.with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
        worker_addrs: workers.each_ref().map(WorkerNode::addr).to_vec(),
    });
    config.query_deadline = goose_vector::QueryDeadline::after_ms(Some(5000));
    let budget =
        goose_vector::ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let _scope = budget.enter();
    let first_job = OnceLock::new();
    // Replace the holder of the nonempty VALUES fragment after its first commit.
    // Its successor needs this exact run to start the subsequent live pair.
    let discover = || {
        if budget
            .fragment_attempts()
            .iter()
            .any(|a| a.committed && a.output_chunks > 0)
        {
            first_job.get_or_init(|| budget.distributed_execution_id().unwrap());
        }
        workers
            .iter()
            .enumerate()
            .map(|(i, w)| {
                let old = i == 0 && first_job.get().is_none();
                (
                    w.addr(),
                    w.instance_id().wrapping_sub(u64::from(old)),
                    w.addr(),
                )
            })
            .collect()
    };
    let mut plan = interior_pair();
    let PhysicalPlan::Union { inputs, .. } = &mut plan else {
        unreachable!()
    };
    let PhysicalPlan::Exchange { input, .. } = &mut inputs[0] else {
        unreachable!()
    };
    let PhysicalPlan::Sort { input, .. } = input.as_mut() else {
        unreachable!()
    };
    **input = PhysicalPlan::Exchange {
        input: Box::new(root_pair()),
        partitioning: goose_ir::Partitioning::Single,
    };
    let (rows, _) = goose_distributed::Coordinator::default()
        .execute_plan_with_stage_membership(
            &plan,
            &config,
            &Default::default(),
            None,
            None,
            Some(StageMembership {
                capacity: 2,
                discover: &discover,
            }),
        )
        .unwrap();
    assert_eq!(first_job.get().copied(), budget.distributed_execution_id());
    let attempts = budget.fragment_attempts();
    let replay = attempts.iter().find(|a| a.committed && a.replay).unwrap();
    let crate::distributed::protocol::WireMessage::WorkerSlots { snapshot, .. } =
        crate::distributed::transport::send_rpc(
            &replay.worker,
            &crate::distributed::protocol::WireMessage::ReadWorkerSlots { after: 0 },
        )
        .unwrap()
    else {
        unreachable!()
    };
    let last_replay = snapshot
        .events
        .iter()
        .rposition(|e| e.stage == replay.stage)
        .unwrap();
    let first_pair = snapshot
        .events
        .iter()
        .position(|e| e.stage != replay.stage)
        .unwrap();
    assert!(
        last_replay < first_pair,
        "predecessor replay must release its seat before pair admission"
    );
    assert_eq!(
        (snapshot.capacity, snapshot.peak, snapshot.occupied),
        (2, 2, 0)
    );
    assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
}

#[test]
fn stage_capacity_keeps_a_spare_available_to_replace_a_failed_member() {
    let mut workers: [_; 3] = std::array::from_fn(|_| {
        WorkerNode::start(
            "127.0.0.1:0",
            ExecutionConfig::default().with_num_drivers(1),
        )
        .unwrap()
    });
    let addrs = workers.each_ref().map(|w| w.addr());
    let candidates = || {
        addrs
            .iter()
            .cloned()
            .map(|addr| (addr.clone(), 1, addr))
            .collect()
    };
    let roster = StageRoster::new(
        &addrs[..2],
        Some(StageMembership {
            capacity: 2,
            discover: &candidates,
        }),
    );
    assert_eq!(roster.workers(1, None).unwrap(), addrs[..2]);
    assert_eq!(roster.opened(), addrs[..2]);
    workers[0].stop();
    roster.check_members();
    assert_eq!(roster.workers(1, None).unwrap(), addrs[1..]);
}

#[test]
fn worker_read_error_does_not_overwrite_prior_exchange_write_error() {
    let with_worker = |msg: &str| {
        let mut err = super::DistributedError::transport(msg);
        let mut report = goose_ir::ErrorReport::new(goose_ir::ErrorCode::Transport, msg);
        report.context.worker_id = Some("worker-1".into());
        err.report = Some(Box::new(report));
        err
    };
    let mut failures = super::FragmentFailures::default();
    assert!(failures.record(
        with_worker("OpenDAL write failed for 's3://b/m': HTTP 500 Internal"),
        true,
    ));
    assert!(!failures.record(
        with_worker("OpenDAL read_range failed for 's3://b/input.parquet': reset"),
        true,
    ));
    let final_err = failures.take().unwrap();
    assert!(
        final_err.message.contains("HTTP 500"),
        "expected preserved exchange write error, got: {}",
        final_err.message
    );
}

#[test]
fn worker_loss_recovery_outlives_slow_health_probe_beyond_write_retry_window() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use crate::distributed::protocol::WireMessage;

    struct StepClock(Arc<AtomicU64>);
    impl goose_ir::runtime::Clock for StepClock {
        fn now_ns(&self) -> u64 {
            self.0.load(Ordering::Acquire)
        }
    }

    let clock_ns = Arc::new(AtomicU64::new(1_000_000_000));
    let host = goose_ir::GlobalContext::builder_from_host()
        .monotonic_clock(Arc::new(StepClock(Arc::clone(&clock_ns))))
        .build();
    let _host = host.enter();

    let probed = Arc::new(AtomicBool::new(false));
    let shutdown = Arc::new(AtomicBool::new(false));
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let lost_addr = socket.local_addr().unwrap().to_string();
    let listener =
        crate::distributed::transport::start_listener(socket, Arc::clone(&shutdown), false, {
            let clock_ns = Arc::clone(&clock_ns);
            let probed = Arc::clone(&probed);
            move |message| match message {
                WireMessage::OpenJob { .. } | WireMessage::ClearJob { .. } => WireMessage::Ack,
                WireMessage::Ping { .. } => {
                    // Simulate a 4-second ARP/TCP probe timeout (> FRAGMENT_RETRY_WINDOW = 3s)
                    // against a killed container or terminated cloud worker.
                    clock_ns.fetch_add(4_000_000_000, Ordering::AcqRel);
                    probed.store(true, Ordering::Release);
                    WireMessage::Error {
                        code: goose_ir::ErrorCode::Transport,
                        message: "No route to host".into(),
                        report: None,
                    }
                }
                WireMessage::RunStage { .. } => WireMessage::Error {
                    code: goose_ir::ErrorCode::Transport,
                    message: "worker vanished mid-stage".into(),
                    report: None,
                },
                _ => WireMessage::Ack,
            }
        })
        .unwrap();

    let healthy = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let healthy_addr = healthy.addr();
    let mut cfg =
        ExecutionConfig::default().with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec![lost_addr.clone(), healthy_addr.clone()],
        });
    cfg.stage_execution_mode = goose_ir::StageExecutionMode::Batch;
    cfg.pipeline_overlap_enabled = false;
    cfg.query_deadline = goose_vector::QueryDeadline::after_ms(Some(60_000));

    let budget =
        goose_vector::ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let _budget_scope = budget.enter();
    let (rows, _) = goose_distributed::Coordinator::default()
        .execute_plan_with_stage_membership(
            &root_pair(),
            &cfg,
            &Default::default(),
            None,
            None,
            None,
        )
        .expect("worker-loss recovery must survive health probes slower than 3s");

    assert!(probed.load(Ordering::Acquire));
    assert_eq!(rows.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    assert_eq!(rows[0].get_row(0), vec![goose_ir::ScalarValue::Int64(17)]);
    let attempts = budget.fragment_attempts();
    assert!(
        attempts
            .iter()
            .any(|a| !a.committed && a.worker == lost_addr),
        "initial attempt must have failed on lost worker: {attempts:?}"
    );
    assert!(
        attempts
            .iter()
            .any(|a| a.committed && a.replay && a.worker == healthy_addr),
        "replacement attempt must succeed on survivor after slow probe: {attempts:?}"
    );

    shutdown.store(true, Ordering::Release);
    listener.thread().unpark();
    listener.join().unwrap();
}
