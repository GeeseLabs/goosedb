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

//! Deterministic protocol simulation of distributed execution.
//!
//! The production coordinator runs SQL on production workers over a [`network`] that strikes at
//! protocol events. A seed picks the query, the scheduling mode, the worker and the event, so a
//! failure names the seed that repeats it. Thread interleaving stays with the operating system:
//! the checks below hold for every interleaving.

mod network;

use std::collections::BTreeSet;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use fastant::Instant;
use goose_distributed::Coordinator;
use goose_distributed::cluster::StageMembership;
use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::test_utils::cluster::coordinator::observe_pools;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::engine::RootOutput;
use goose_io::IoGlobalContext;
use goose_io::SpillCapacityPolicy;
use goose_io::SpillFaultHook;
use goose_io::SpillGovernor;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::StageExecutionMode;
use goose_ir::runtime::EntropyDomain;
use goose_ir::runtime::SplitMix64;
use goose_session::SessionContext;
use goose_test_utils::fixtures::row_batch;
use goose_vector::ContainerMemory;
use goose_vector::FragmentAttempt;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::check_trace_quiescent;
use parking_lot::Condvar;
use parking_lot::Mutex;

use self::network::CancelAt;
use self::network::Fault;
use self::network::FaultKind;
use self::network::HUNG;
use self::network::Network;
use self::network::Observed;
use self::network::Request;

const NODES: usize = 4;
/// Worlds that may still start, over all tests. Each holds some hundred sockets.
static WORLDS: Mutex<usize> = Mutex::new(5);
static WORLD_ENDED: Condvar = Condvar::new();

/// Each query, and whether its order is part of the result.
const QUERIES: [(&str, bool); 6] = [
    (
        "SELECT k, COUNT(*), SUM(v), MIN(tag) FROM fact GROUP BY k",
        false,
    ),
    (
        "SELECT d.name, COUNT(*), SUM(f.v + d.w) FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.name",
        false,
    ),
    (
        "SELECT f.id, f.tag, d.name FROM fact f LEFT JOIN dim d ON f.k = d.k",
        false,
    ),
    (
        "SELECT id, v, tag FROM fact ORDER BY v DESC, id LIMIT 700",
        true,
    ),
    (
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, id), \
         SUM(v) OVER (PARTITION BY k ORDER BY id) FROM fact",
        false,
    ),
    (
        "WITH t AS (SELECT k, SUM(v) AS s, COUNT(*) AS n FROM fact GROUP BY k) \
         SELECT a.k, a.s, b.n FROM t a JOIN t b ON a.k = b.k + 1",
        false,
    ),
];

type Rows = Vec<Vec<V>>;

fn session(config: ExecutionConfig, host: Arc<GlobalContext>) -> SessionContext {
    let mut ctx = SessionContext::with_config_for_host(config, host);
    let fact = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let batches = (0..12).map(|batch| {
        let ids = batch * 250..(batch + 1) * 250i64;
        // One hot key, some nulls, and keys that the dimension lacks.
        let key = |i: i64| match i % 10 {
            0 => V::Null(DataType::Int64),
            1..4 => V::Int64(7),
            _ => V::Int64(i * 31 % 61),
        };
        row_batch(
            &fact,
            &[
                ids.clone().map(V::Int64).collect(),
                ids.clone().map(key).collect(),
                ids.clone()
                    .map(|i| V::Int64(i * 7919 % 1009 - 500))
                    .collect(),
                ids.map(|i| V::Utf8(format!("tag-{:03}", i % 113)))
                    .collect(),
            ],
        )
    });
    ctx.register_memory("fact", fact.clone(), batches.collect());
    let dim = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("w", DataType::Int64, false),
    ]);
    let batch = row_batch(
        &dim,
        &[
            (0..40).map(V::Int64).collect(),
            (0..40).map(|k| V::Utf8(format!("dim-{}", k % 9))).collect(),
            (0..40).map(|k| V::Int64(k * k)).collect(),
        ],
    );
    ctx.register_memory("dim", dim, vec![batch]);
    ctx
}

fn rows(batches: &[RowVector], ordered: bool) -> Rows {
    let mut rows: Rows = batches
        .iter()
        .flat_map(|batch| batch.active_indices().map(|i| batch.get_row(i)))
        .collect();
    if !ordered {
        rows.sort();
    }
    rows
}

fn draws(seed: u64) -> SplitMix64 {
    SplitMix64::new(EntropyDomain::Faults.derive_seed(seed))
}

/// Runs `check` for every seed and reports every seed that failed.
fn sweep<T: Send>(seeds: u64, check: impl Fn(u64) -> T + Sync) -> Vec<T> {
    let check = &check;
    let run = |seed| {
        let mut worlds = WORLDS.lock();
        while *worlds == 0 {
            WORLD_ENDED.wait(&mut worlds);
        }
        *worlds -= 1;
        drop(worlds);
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| check(seed)));
        *WORLDS.lock() += 1;
        WORLD_ENDED.notify_one();
        result.map_err(|_| seed)
    };
    let results: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..seeds)
            .map(|seed| scope.spawn(move || run(seed)))
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });
    let failures: Vec<_> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert!(failures.is_empty(), "failed seeds, see above: {failures:?}");
    results.into_iter().filter_map(Result::ok).collect()
}

/// Where a cancellation arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// Before the coordinator has contacted a worker.
    Queued,
    Dispatch,
    Scan,
    Exchange,
    Spill,
    Gather,
    /// While a worker holds its lease but never replies.
    Unresponsive,
}

const PHASES: [Phase; 7] = [
    Phase::Queued,
    Phase::Dispatch,
    Phase::Scan,
    Phase::Exchange,
    Phase::Spill,
    Phase::Gather,
    Phase::Unresponsive,
];

#[derive(Clone, Debug)]
struct Scenario {
    seed: u64,
    query: usize,
    mode: StageExecutionMode,
    /// Whether the exchanges write every partition to disk.
    spill: bool,
    /// Whether a second worker may start on a fragment that takes long.
    speculation: bool,
    faults: Vec<Fault>,
    cancel: Option<(Phase, usize)>,
}

struct Report {
    observed: Observed,
    zombie_replies: usize,
    attempts: Vec<FragmentAttempt>,
    spill_steps: usize,
    cancelled: bool,
    completed: bool,
}

/// Cancels the query from inside its first spill write.
struct CancelSpill {
    flag: Arc<AtomicBool>,
    cancellation: Box<dyn Fn() + Send + Sync>,
}

impl SpillFaultHook for CancelSpill {
    fn before_write(&self, _: &Path, _: u64, _: usize) -> std::io::Result<Option<usize>> {
        if !self.flag.swap(true, Ordering::AcqRel) {
            (self.cancellation)();
        }
        Ok(None)
    }
}

/// Runs one query against a cluster of [`NODES`] workers, and a second one once the network has
/// healed. Checks everything that must hold whatever happened to the first: the rows, the
/// attempts, the memory and the spill trace.
fn simulate(scenario: &Scenario) -> Report {
    let (sql, ordered) = QUERIES[scenario.query];
    let host = GlobalContext::isolated()
        .parallelism(2)
        .cgroup_memory_limit_bytes(Some(512 << 20))
        .build();
    let governor = Arc::new(SpillGovernor::with_policy(SpillCapacityPolicy::explicit(
        None, 0,
    )));
    host.set_extension(Arc::new(
        IoGlobalContext::default().with_spill_governor(governor.clone()),
    ));
    let _host = host.enter();
    let container = ContainerMemory::current_for_host(&host).unwrap();
    let workspace = container.spill_workspace();
    workspace.enable_trace();

    let reference = session(
        ExecutionConfig::default().with_num_drivers(1),
        Arc::clone(&host),
    );
    let plan = reference
        .physical_query_plan(&reference.query_logical_plan(sql).unwrap())
        .unwrap();
    let (expected, _) = Coordinator::default()
        .execute_plan(&plan, reference.config(), reference.catalog())
        .unwrap();
    let expected = rows(&expected, ordered);
    assert!(!expected.is_empty());

    let dir = tempfile::tempdir().unwrap();
    let mut config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_memory_limit_bytes(Some(64 << 20));
    config.shuffle_force_spill = scenario.spill;
    config.stage_execution_mode = scenario.mode;
    config.speculation.enabled = scenario.speculation;
    config.pipeline_overlap_enabled = scenario.mode != StageExecutionMode::Batch;
    let flag = Arc::new(AtomicBool::new(false));
    let at = |request, node| {
        Some(CancelAt {
            request,
            node,
            flag: flag.clone(),
        })
    };
    let cancel_at = match scenario.cancel {
        Some((Phase::Dispatch, node)) => at(Request::OpenJob, node),
        Some((Phase::Scan | Phase::Unresponsive, node)) => at(Request::RunStage, node),
        Some((Phase::Exchange, node)) => at(Request::Fetch, node),
        _ => None,
    };
    let spill_dir = |node: usize| -> PathBuf { dir.path().join(node.to_string()) };
    let network = Arc::new(Network::start(
        &config,
        |node| goose_lakehouse::io_storage_provider_with_spill_dir(Some(spill_dir(node))),
        NODES,
        scenario.faults.clone(),
        cancel_at,
    ));
    config.execution_mode = ExecutionMode::DistributedTcp {
        worker_addrs: network.nodes.iter().map(|n| n.addr.clone()).collect(),
    };

    let mut output: Option<RootOutput> = None;
    let gathered = Arc::new(Mutex::new(Vec::new()));
    match scenario.cancel {
        Some((Phase::Queued, _)) => flag.store(true, Ordering::Release),
        Some((Phase::Spill, _)) => governor.set_fault_hook(Some(Arc::new(CancelSpill {
            flag: flag.clone(),
            cancellation: Box::new(network.cancellation()),
        }))),
        Some((Phase::Gather, _)) => {
            let (flag, cancellation) = (flag.clone(), network.cancellation());
            let gathered = gathered.clone();
            output = Some(Arc::new(move |batch| {
                gathered.lock().push(batch);
                if !flag.swap(true, Ordering::AcqRel) {
                    cancellation();
                }
                Ok(())
            }));
        }
        _ => {}
    }

    let mut coordinator = Coordinator::default();
    let pools = observe_pools(&mut coordinator);
    let (done, results) = mpsc::channel();
    let (heal, healed) = mpsc::channel::<Vec<String>>();
    let query = {
        let (host, network, flag) = (host.clone(), network.clone(), flag.clone());
        std::thread::spawn(move || {
            let _host = host.enter();
            let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
            let _budget = budget.enter();
            let run = |sql: &str, config: &ExecutionConfig, flag, output: Option<&RootOutput>| {
                let ctx = session(config.clone(), Arc::clone(&host));
                let plan = ctx
                    .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
                    .unwrap();
                let discover = || network.members();
                let membership = StageMembership {
                    capacity: NODES,
                    discover: &discover,
                };
                let result = coordinator.execute_plan_with_options(
                    &plan,
                    ctx.config(),
                    ctx.catalog(),
                    goose_distributed::cluster::ExecuteOptions {
                        cancel: flag,
                        membership: Some(membership),
                        output,
                        ..Default::default()
                    },
                );
                let result = result.map(|(batches, _)| batches).map_err(|e| (*e).clone());
                let _ = done.send((result, budget.fragment_attempts()));
            };
            run(sql, &config, Some(flag), output.as_ref());
            let Ok(worker_addrs) = healed.recv() else {
                return;
            };
            config.execution_mode = ExecutionMode::DistributedTcp { worker_addrs };
            run("SELECT COUNT(*) FROM fact", &config, None, None);
        })
    };
    let hangs = |_| panic!("a query hangs in {scenario:?}: {}", network.describe());
    let (result, attempts) = results.recv_timeout(HUNG).unwrap_or_else(hangs);
    let observed = network.finish();
    let zombie_replies = network.await_zombies();
    governor.set_fault_hook(None);
    heal.send(network.reachable()).unwrap();
    let (next, _) = results.recv_timeout(HUNG).unwrap_or_else(hangs);
    let next = next.unwrap_or_else(|e| panic!("the query after {scenario:?}: {e:?}"));
    assert_eq!(rows(&next, false), [[V::Int64(3000)]], "after {scenario:?}");
    query.join().unwrap();

    let cancelled = flag.load(Ordering::Acquire);
    let completed = result.is_ok();
    match result {
        Ok(_) if cancelled => panic!("{scenario:?} ignored its cancellation"),
        Ok(mut batches) => {
            batches.append(&mut gathered.lock());
            let actual = rows(&batches, ordered);
            assert_eq!(actual.len(), expected.len(), "row count of {scenario:?}");
            for (i, (actual, expected)) in actual.iter().zip(&expected).enumerate() {
                assert_eq!(actual, expected, "row {i} of {scenario:?}");
            }
        }
        // Interactive stages keep no output to replay, so losing a worker may fail the query.
        Err(error) if !cancelled && scenario.mode == StageExecutionMode::Interactive => {
            assert!(!observed.struck.is_empty(), "{scenario:?}: {error:?}");
            assert_eq!(error.code, ErrorCode::Transport, "{scenario:?}: {error:?}");
        }
        Err(error) => {
            assert!(cancelled, "{scenario:?}: {error:?}\n{}", network.describe());
            assert_eq!(error.code, ErrorCode::Cancelled, "{scenario:?}: {error:?}");
        }
    }

    // No attempt runs under the identity of another, whether it was fenced, lost or replaced.
    let ids: BTreeSet<_> = attempts.iter().map(|attempt| attempt.attempt).collect();
    assert_eq!(ids.len(), attempts.len(), "{scenario:?}: {attempts:?}");

    let pools: Vec<_> = pools.try_iter().collect();
    for pool in &pools {
        assert_eq!(pool.reserved_bytes(), 0, "coordinator pool in {scenario:?}");
    }
    let network = Arc::into_inner(network).unwrap_or_else(|| panic!("query thread has ended"));
    let idle_by = Instant::now() + HUNG;
    for (id, node) in network.nodes.iter().enumerate() {
        // A crashed worker never hears that its job is over. Its process takes everything along.
        if network.crashed(id) {
            continue;
        }
        let memory = &node.worker.state().memory;
        while node.worker.active_tasks() > 0 || memory.reserved_bytes() > 0 {
            assert!(
                Instant::now() < idle_by,
                "worker {id} keeps {} tasks, {} bytes ({} in partitions) after {scenario:?}: {}",
                node.worker.active_tasks(),
                memory.reserved_bytes(),
                node.worker.partition_store().reserved_bytes(),
                network.describe()
            );
            std::thread::yield_now();
        }
    }
    let memories: Vec<_> = network
        .nodes
        .iter()
        .map(|node| node.worker.state().memory.clone())
        .collect();
    drop(network);
    for memory in memories {
        assert_eq!(memory.reserved_bytes(), 0, "stopped worker in {scenario:?}");
    }

    let mut trace = workspace.take_trace();
    // Operators charge the data pool while another thread records a spill transition, so the
    // sampled counter is not part of the transition here.
    for frame in &mut trace {
        frame.after.data_pool_active_bytes = frame.before.data_pool_active_bytes;
    }
    check_trace_quiescent(&trace).unwrap_or_else(|e| panic!("{scenario:?}: {e:?}"));
    Report {
        observed,
        zombie_replies,
        attempts,
        spill_steps: trace.len(),
        cancelled,
        completed,
    }
}

fn mode(draws: &mut SplitMix64) -> StageExecutionMode {
    match draws.below(3) {
        0 => StageExecutionMode::Auto,
        1 => StageExecutionMode::Batch,
        _ => StageExecutionMode::Interactive,
    }
}

fn scenario(seed: u64, draws: &mut SplitMix64) -> Scenario {
    Scenario {
        seed,
        query: (seed % QUERIES.len() as u64) as usize,
        mode: mode(draws),
        spill: draws.below(2) == 0,
        speculation: seed / QUERIES.len() as u64 % 2 == 1,
        faults: Vec::new(),
        cancel: None,
    }
}

#[test]
fn a_silent_worker_loses_its_lease_and_its_late_result() {
    let reports = sweep(24, |seed| {
        let mut draws = draws(seed);
        let mut scenario = scenario(seed, &mut draws);
        scenario.faults.push(Fault {
            node: draws.below(NODES as u64) as usize,
            stage: draws.below(2) as usize,
            kind: match draws.below(3) {
                0 => FaultKind::HangPastQuery,
                _ => FaultKind::Hang,
            },
        });
        simulate(&scenario)
    });
    let zombies: usize = reports.iter().map(|r| r.zombie_replies).sum();
    assert!(zombies >= 12, "only {zombies} zombies answered");
    let completed = reports.iter().filter(|r| r.completed).count();
    println!("{zombies} zombies answered, {completed} of 24 queries completed");
}

#[test]
fn crashed_and_replayed_partitions_match_a_single_node() {
    let kinds = [
        FaultKind::CrashBefore,
        FaultKind::CrashAfter,
        FaultKind::LoseReply,
    ];
    let reports = sweep(36, |seed| {
        let mut draws = draws(seed);
        let mut scenario = scenario(seed, &mut draws);
        scenario.faults.push(Fault {
            node: draws.below(NODES as u64) as usize,
            stage: draws.below(2) as usize,
            kind: kinds[(seed / QUERIES.len() as u64) as usize % kinds.len()],
        });
        simulate(&scenario)
    });
    for kind in kinds {
        let struck = reports.iter().flat_map(|r| &r.observed.struck);
        let struck = struck.filter(|fault| fault.kind == kind).count();
        assert!(struck >= 6, "{kind:?} struck only {struck} times");
    }
    let completed = reports.iter().filter(|r| r.completed).count();
    println!("{completed} of 36 queries completed");
    let replays = reports
        .iter()
        .flat_map(|r| &r.attempts)
        .filter(|a| a.replay);
    assert!(replays.count() > 0, "no fragment was replayed");
}

#[test]
fn cancellation_in_every_phase_stops_all_work() {
    let phases = PHASES.len() as u64;
    let reports = sweep(phases * 5, |seed| {
        let mut draws = draws(seed);
        let phase = PHASES[(seed % phases) as usize];
        let mut scenario = scenario(seed / phases, &mut draws);
        let node = draws.below(NODES as u64) as usize;
        scenario.seed = seed;
        scenario.spill |= phase == Phase::Spill;
        scenario.cancel = Some((phase, node));
        if phase == Phase::Unresponsive {
            scenario.faults.push(Fault {
                node,
                stage: 0,
                kind: FaultKind::Stuck,
            });
        }
        (phase, simulate(&scenario))
    });
    for phase in PHASES {
        let runs = reports.iter().filter(|(p, _)| *p == phase);
        let cancelled = runs.filter(|(_, report)| report.cancelled).count();
        assert_eq!(cancelled, 5, "{phase:?} did not cancel every query");
    }
    let queued = reports.iter().filter(|(p, _)| *p == Phase::Queued);
    for (_, report) in queued {
        assert!(report.observed.requests.is_empty(), "a queued query ran");
    }
}

#[test]
fn spilled_exchanges_leave_a_valid_workspace_trace() {
    let reports = sweep(6, |seed| {
        let mut draws = draws(seed);
        let mut scenario = scenario(seed, &mut draws);
        scenario.spill = true;
        simulate(&scenario)
    });
    assert!(
        reports.iter().all(|r| r.spill_steps > 0),
        "a run did not spill"
    );
}
