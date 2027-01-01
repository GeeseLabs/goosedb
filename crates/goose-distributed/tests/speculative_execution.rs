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

//! Backup execution of straggling stage fragments over real worker RPC.

#[path = "common/rows.rs"]
mod rows;

use std::any::Any;
use std::collections::HashMap;
use std::net::TcpListener;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use goose_distributed::Coordinator;
use goose_distributed::DistributedGlobalContext;
use goose_distributed::WorkerNode;
use goose_distributed::protocol::WireMessage;
use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::test_utils::cluster::worker::handle_worker_request;
use goose_distributed::test_utils::transport::listener::start_listener;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlan;
use goose_exec::ShuffleMode;
use goose_exec::SpeculationConfig;
use goose_exec::SpeculationCounters;
use goose_exec::StageExecutionMode;
use goose_exec::engine::RootOutput;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_vector::FragmentAttempt;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::ShuffleStore;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkDriverWriter;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

const WORKERS: usize = 4;
const STRAGGLER: usize = 1;
const ROWS: i64 = 6_400;
const BATCH_ROWS: i64 = 100;

#[derive(Clone, Copy, PartialEq)]
enum Pace {
    Normal,
    /// Every read blocks until its attempt is cancelled.
    Stalled,
    /// The first read takes this long.
    Slow(Duration),
}

/// The table `t`, as one worker reads it.
struct Scan {
    data: MemoryTableSource,
    pace: Pace,
    stall_reads: AtomicBool,
    reads: AtomicUsize,
    cancelled_reads: AtomicUsize,
}

fn schema() -> Schema {
    Schema::new(vec![Field::new("n", DataType::Int64, false)])
}

impl Scan {
    fn new(pace: Pace) -> Arc<Self> {
        let batches = (0..ROWS / BATCH_ROWS)
            .map(|batch| {
                let start = batch * BATCH_ROWS;
                let values = (start..start + BATCH_ROWS).map(ScalarValue::Int64);
                rows::make_batch(&schema(), vec![values.collect()])
            })
            .collect();
        Arc::new(Self {
            data: MemoryTableSource::new("t", schema(), batches),
            pace,
            stall_reads: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            cancelled_reads: AtomicUsize::new(0),
        })
    }
}

impl TableSource for Scan {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn encode_stage_source(&self, _: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        Ok(Some(Vec::new()))
    }

    fn name(&self) -> &str {
        self.data.name()
    }

    fn schema(&self) -> &Schema {
        self.data.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.data.estimated_size_bytes()
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.data.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let first = self.reads.fetch_add(1, Ordering::AcqRel) == 0;
        let stall = self.pace == Pace::Stalled || self.stall_reads.load(Ordering::Acquire);
        if stall {
            let budget = ScanByteBudget::current();
            let stop = budget.read_cancellation().expect("worker reads can stop");
            for _ in 0..6_000 {
                if stop.load(Ordering::Acquire) {
                    self.cancelled_reads.fetch_add(1, Ordering::AcqRel);
                    exn::bail!(IoError::new(ErrorCode::Cancelled, "Storage read cancelled"));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            panic!("a stalled read was never cancelled");
        }
        match self.pace {
            Pace::Normal | Pace::Stalled => {}
            Pace::Slow(delay) if first => std::thread::sleep(delay),
            Pace::Slow(_) => {}
        }
        self.data.read_morsel(morsel, batch_size)
    }
}

/// Serves `scan` to stages, counts the rows of sinks and stores shuffles through goose-io.
struct Storage {
    scan: Arc<Scan>,
    io: Arc<dyn WorkerStorageProvider>,
}

struct CountingWriter(u64);

impl SinkDriverWriter for CountingWriter {
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        self.0 += batch.active_rows() as u64;
        Ok(())
    }

    fn finish(self: Box<Self>) -> exn::Result<Vec<u8>, IoError> {
        Ok(self.0.to_le_bytes().to_vec())
    }
}

fn sum<'a>(outcomes: impl IntoIterator<Item = &'a Vec<u8>>) -> u64 {
    outcomes
        .into_iter()
        .map(|rows| u64::from_le_bytes(rows.as_slice().try_into().unwrap()))
        .sum()
}

impl SinkRuntime for Storage {
    fn open_shuffle_store(
        &self,
        uri: &str,
        credentials: Vec<WireGrantEntry>,
        cancelled: Option<Arc<AtomicBool>>,
    ) -> exn::Result<Option<Arc<dyn ShuffleStore>>, IoError> {
        self.io.open_shuffle_store(uri, credentials, cancelled)
    }

    fn is_single_file_target(&self, _: &SinkSpec) -> bool {
        false
    }

    fn new_run_id(&self) -> String {
        "run".into()
    }

    fn validate_run_id(&self, _: &str) -> exn::Result<(), IoError> {
        Ok(())
    }

    fn staging_dir_for(&self, _: &str, _: &str) -> PathBuf {
        PathBuf::new()
    }

    fn cleanup_staging_dir(&self, _: &Path) {}

    fn open_driver_writer(
        &self,
        _: &SinkSpec,
        _: &Schema,
        _: &Path,
        _: usize,
        _: usize,
    ) -> exn::Result<Box<dyn SinkDriverWriter>, IoError> {
        Ok(Box::new(CountingWriter(0)))
    }

    fn encode_worker_outcomes(&self, outcomes: &[Vec<u8>]) -> exn::Result<Vec<u8>, IoError> {
        Ok(sum(outcomes).to_le_bytes().to_vec())
    }

    fn commit_sink_local(
        &self,
        _: &SinkSpec,
        _: &Schema,
        _: &[Vec<u8>],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        unreachable!("sinks in these tests are distributed")
    }

    fn commit_sink_distributed(
        &self,
        spec: &SinkSpec,
        _: &Schema,
        _: &Path,
        outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<SinkCommitInfo, IoError> {
        assert_eq!(outcomes.len(), WORKERS, "one outcome per fragment");
        Ok(SinkCommitInfo {
            target_path: spec.target_path.clone(),
            format: spec.format.clone(),
            write_mode: spec.write_mode,
            rows_written: sum(outcomes.iter().map(|(_, rows)| rows)),
            files_written: WORKERS as u64,
            bytes_written: 0,
            output_files: Vec::new(),
            snapshot_id: None,
            format_version: None,
            detail_summary: None,
            payload: None,
        })
    }
}

impl WorkerStorageProvider for Storage {
    fn decode_stage_source(
        &self,
        _: &str,
        _: &Schema,
        _: &[u8],
        _: Vec<WireGrantEntry>,
        _: bool,
    ) -> exn::Result<Arc<dyn TableSource>, IoError> {
        Ok(Arc::clone(&self.scan) as Arc<dyn TableSource>)
    }

    fn execute_compaction_task_json(&self, _: &[u8]) -> exn::Result<Vec<u8>, IoError> {
        unreachable!("no compaction in these tests")
    }
}

#[derive(Default)]
struct Cancels {
    attempts: AtomicUsize,
    jobs: AtomicUsize,
}

struct Peer {
    /// Address behind a listener that counts cancellations. It cannot stream root rows.
    counted_addr: String,
    cancels: Arc<Cancels>,
    scan: Arc<Scan>,
    node: WorkerNode,
}

struct Cluster {
    peers: Vec<Peer>,
    stop: Arc<AtomicBool>,
    listeners: Vec<JoinHandle<()>>,
}

#[derive(Clone, Copy, PartialEq)]
enum BackupFault {
    None,
    FailTransport,
    Stall,
}

impl Cluster {
    /// Worker [`STRAGGLER`] reads at `pace` and the others at full speed.
    fn start(pace: Pace) -> Self {
        Self::start_with_backup_fault(pace, BackupFault::None)
    }

    fn start_with_backup_fault(pace: Pace, backup_fault: BackupFault) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let mut listeners = Vec::new();
        let peers = (0..WORKERS)
            .map(|index| {
                let scan = Scan::new(if index == STRAGGLER {
                    pace
                } else {
                    Pace::Normal
                });
                let node = WorkerNode::start_with_storage(
                    "127.0.0.1:0",
                    ExecutionConfig::default().with_num_drivers(1),
                    Arc::new(Storage {
                        scan: Arc::clone(&scan),
                        io: goose_lakehouse::io_storage_provider(),
                    }),
                )
                .unwrap();
                let cancels = Arc::new(Cancels::default());
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let counted_addr = listener.local_addr().unwrap().to_string();
                let (state, seen, shutdown, peer_scan) = (
                    node.state().clone(),
                    Arc::clone(&cancels),
                    stop.clone(),
                    Arc::clone(&scan),
                );
                let respond = move |msg: WireMessage| {
                    match &msg {
                        WireMessage::CancelAttempt { .. } => {
                            seen.attempts.fetch_add(1, Ordering::AcqRel);
                        }
                        WireMessage::CancelJob { .. } => {
                            seen.jobs.fetch_add(1, Ordering::AcqRel);
                        }
                        WireMessage::RunStage {
                            stage,
                            outgoing: Some(_),
                            ..
                        } if index != STRAGGLER && stage.worker_id == STRAGGLER => {
                            match backup_fault {
                                BackupFault::None => {}
                                BackupFault::FailTransport => {
                                    return WireMessage::error(
                                        ErrorCode::Transport,
                                        "injected backup failure",
                                    );
                                }
                                BackupFault::Stall => {
                                    peer_scan.stall_reads.store(true, Ordering::Release);
                                    let reply = handle_worker_request(msg, &state, &shutdown);
                                    peer_scan.stall_reads.store(false, Ordering::Release);
                                    return reply;
                                }
                            }
                        }
                        _ => {}
                    }
                    handle_worker_request(msg, &state, &shutdown)
                };
                listeners.push(start_listener(listener, stop.clone(), false, respond).unwrap());
                Peer {
                    counted_addr,
                    cancels,
                    scan,
                    node,
                }
            })
            .collect();
        Self {
            peers,
            stop,
            listeners,
        }
    }

    fn counted_addrs(&self) -> Vec<String> {
        self.peers.iter().map(|p| p.counted_addr.clone()).collect()
    }

    fn direct_addrs(&self) -> Vec<String> {
        self.peers.iter().map(|p| p.node.addr()).collect()
    }

    /// Nothing of a finished query may remain on any worker, including a cancelled attempt.
    fn assert_released(&self) {
        for (index, peer) in self.peers.iter().enumerate() {
            let state = peer.node.state();
            let held = || {
                (
                    peer.node.active_tasks(),
                    state.memory.reserved_bytes(),
                    state.partition_store.reserved_bytes(),
                )
            };
            for _ in 0..1_000 {
                if held() == (0, 0, 0) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(held(), (0, 0, 0), "worker {index} kept tasks or memory");
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for listener in self.listeners.drain(..) {
            listener.thread().unpark();
            let _ = listener.join();
        }
    }
}

fn catalog() -> HashMap<String, Arc<dyn TableSource>> {
    HashMap::from([(
        "t".to_owned(),
        Scan::new(Pace::Normal) as Arc<dyn TableSource>,
    )])
}

fn scan() -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema()),
    }
}

fn exchange(input: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Exchange {
        input: Box::new(input),
        partitioning: Partitioning::Hash(vec![col("n")], WORKERS),
    }
}

fn config(worker_addrs: Vec<String>) -> ExecutionConfig {
    let mut config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedTcp { worker_addrs });
    // A live producer and consumer pair cannot be replayed one fragment at a time.
    config.stage_execution_mode = StageExecutionMode::Batch;
    config.speculation = SpeculationConfig {
        min_delay: Duration::from_millis(50),
        ..SpeculationConfig::default()
    };
    config
}

/// Sorted values, so that a lost or repeated row changes the comparison.
fn values(batches: &[RowVector]) -> Vec<i64> {
    let mut values: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.clone().into_compact();
            (0..batch.num_rows)
                .map(|row| match batch.columns[0].get_scalar(row) {
                    ScalarValue::Int64(n) => n,
                    other => panic!("unexpected value {other:?}"),
                })
                .collect::<Vec<_>>()
        })
        .collect();
    values.sort_unstable();
    values
}

fn run(
    cluster: &Cluster,
    plan: &PhysicalPlan,
    config: &ExecutionConfig,
) -> (Vec<RowVector>, ExecutionProfile, Vec<FragmentAttempt>) {
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let _budget = budget.enter();
    let storage = Arc::new(Storage {
        scan: Arc::clone(&cluster.peers[0].scan),
        io: goose_lakehouse::io_storage_provider(),
    });
    let (rows, profile) = Coordinator::with_sink_runtime(storage)
        .execute_plan(plan, config, &catalog())
        .unwrap();
    (rows, profile, budget.fragment_attempts())
}

fn assert_one_backup_won(profile: &ExecutionProfile) {
    assert_eq!(
        profile.speculation,
        SpeculationCounters {
            speculative_tasks_launched: 1,
            speculative_tasks_won: 1,
        }
    );
}

/// Each fragment has one committed attempt, and the straggler's ran on another worker.
fn assert_committed_once(attempts: &[FragmentAttempt], straggler: &str) {
    let mut committed = HashMap::<_, Vec<_>>::new();
    for attempt in attempts.iter().filter(|a| a.committed) {
        committed
            .entry((attempt.stage, attempt.shard))
            .or_default()
            .push(attempt);
    }
    assert!(committed.values().all(|winners| winners.len() == 1));
    let lost: Vec<_> = attempts.iter().filter(|a| !a.committed).collect();
    let [lost] = lost.as_slice() else {
        panic!("expected one losing attempt, got {lost:?}");
    };
    assert_eq!((lost.shard, lost.worker.as_str()), (STRAGGLER, straggler));
    let winner = committed[&(lost.stage, lost.shard)][0];
    assert_ne!(winner.worker, straggler);
    assert!(winner.replay && winner.attempt != lost.attempt);
}

fn backup_replaces_straggler(object_store: bool) {
    let cluster = Cluster::start(Pace::Stalled);
    let mut config = config(cluster.counted_addrs());
    let shuffle_dir = tempfile::tempdir().unwrap();
    if object_store {
        config.shuffle_mode = ShuffleMode::ObjectStore;
        config.shuffle_uri = Some(shuffle_dir.path().to_string_lossy().into_owned());
    }
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&host));
    let before = DistributedGlobalContext::of(&host).speculation();
    let (rows, profile, attempts) = run(&cluster, &exchange(scan()), &config);

    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_one_backup_won(&profile);
    let total = DistributedGlobalContext::of(&host).speculation();
    assert!(total.speculative_tasks_launched > before.speculative_tasks_launched);
    assert!(total.speculative_tasks_won > before.speculative_tasks_won);

    let straggler = &cluster.peers[STRAGGLER];
    assert_committed_once(&attempts, &straggler.counted_addr);
    assert_eq!(straggler.scan.cancelled_reads.load(Ordering::Acquire), 1);
    for (index, peer) in cluster.peers.iter().enumerate() {
        let attempts = peer.cancels.attempts.load(Ordering::Acquire);
        assert_eq!(attempts, usize::from(index == STRAGGLER), "worker {index}");
        // The straggler keeps the job, and still runs its fragment of the next stage.
        assert_eq!(peer.cancels.jobs.load(Ordering::Acquire), 0);
    }
    cluster.assert_released();
}

#[test]
fn backup_replaces_stalled_shuffle_producer() {
    backup_replaces_straggler(false);
}

#[test]
fn backup_replaces_stalled_object_store_shuffle_producer() {
    backup_replaces_straggler(true);
}

#[test]
fn backup_replaces_stalled_root_fragment_for_collected_and_streamed_rows() {
    let cluster = Cluster::start(Pace::Stalled);
    let config = config(cluster.direct_addrs());
    let (rows, profile, attempts) = run(&cluster, &scan(), &config);
    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_one_backup_won(&profile);
    assert_committed_once(&attempts, &cluster.peers[STRAGGLER].node.addr());
    cluster.assert_released();

    let streamed = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&streamed);
    let output: RootOutput = Arc::new(move |batch| {
        sink.lock().push(batch);
        Ok(())
    });
    let (rows, profile) = Coordinator::default()
        .execute_plan_with_options(
            &scan(),
            &config,
            &catalog(),
            goose_distributed::cluster::ExecuteOptions {
                output: Some(&output),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(rows.is_empty());
    assert_eq!(values(&streamed.lock()), (0..ROWS).collect::<Vec<_>>());
    assert_one_backup_won(&profile);
    cluster.assert_released();
}

#[test]
fn slow_sink_fragment_is_never_backed_up() {
    let cluster = Cluster::start(Pace::Slow(Duration::from_millis(600)));
    let config = config(cluster.counted_addrs());
    let sink = PhysicalPlan::Sink {
        input: Box::new(scan()),
        spec: SinkSpec::new(
            "out",
            SinkFormat::Custom("counting".into()),
            SinkWriteMode::Overwrite,
        ),
    };
    let (_, profile, _) = run(&cluster, &sink, &config);
    assert_eq!(profile.sink_summary.unwrap().rows_written, ROWS as u64);
    assert_eq!(profile.speculation, SpeculationCounters::default());
    // The same delay does back up a fragment without side effects.
    let cluster = Cluster::start(Pace::Slow(Duration::from_millis(600)));
    let config = self::config(cluster.counted_addrs());
    let (rows, profile, _) = run(&cluster, &exchange(scan()), &config);
    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(profile.speculation.speculative_tasks_launched, 1);
    cluster.assert_released();
}

#[test]
fn ineligible_stages_launch_no_backup() {
    let cluster = Cluster::start(Pace::Normal);
    let mut config = config(cluster.counted_addrs());
    config.speculation.min_delay = SpeculationConfig::default().min_delay;
    let (rows, profile, _) = run(&cluster, &exchange(scan()), &config);
    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(profile.speculation, SpeculationCounters::default());

    let cluster = Cluster::start(Pace::Slow(Duration::from_millis(600)));
    let mut config = self::config(cluster.counted_addrs());
    config.speculation.enabled = false;
    let (rows, profile, _) = run(&cluster, &exchange(scan()), &config);
    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(profile.speculation, SpeculationCounters::default());

    let cluster = Cluster::start(Pace::Slow(Duration::from_millis(600)));
    let mut config = self::config(cluster.counted_addrs());
    config.stage_execution_mode = StageExecutionMode::Interactive;
    let (rows, profile, _) = run(&cluster, &exchange(scan()), &config);
    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(profile.speculation, SpeculationCounters::default());

    // Both copies of a fragment would be charged to the query's scan allowance.
    let cluster = Cluster::start(Pace::Slow(Duration::from_millis(600)));
    let config = self::config(cluster.counted_addrs());
    let budget =
        ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(1 << 30));
    let _budget = budget.enter();
    let (_, profile) = Coordinator::default()
        .execute_plan(&exchange(scan()), &config, &catalog())
        .unwrap();
    assert_eq!(profile.speculation, SpeculationCounters::default());
}

#[test]
fn trigger_requires_peers_and_bounds_overhead() {
    let config = SpeculationConfig::default();
    let required: Vec<_> = [2, 3, 4, 8, 10, 40]
        .map(|width| config.required_completions(width))
        .into();
    // Two and three fragments cannot reach 75% with one still running.
    assert_eq!(required, [2, 3, 3, 6, 8, 30]);
    let backups: Vec<_> = [4, 10, 19, 20, 100]
        .map(|width| config.max_backups(width))
        .into();
    assert_eq!(backups, [1, 1, 1, 2, 10]);

    let ms = Duration::from_millis;
    // 2.5 times the median of 400 ms, unaffected by one slow peer.
    assert_eq!(
        config.threshold(&mut [ms(9_000), ms(400), ms(300)]),
        ms(1_000)
    );
    assert_eq!(config.threshold(&mut [ms(5), ms(6), ms(7)]), ms(500));
    assert_eq!(config.threshold(&mut []), Duration::MAX);
}

#[test]
fn backup_failure_still_lets_primary_succeed() {
    let cluster = Cluster::start_with_backup_fault(
        Pace::Slow(Duration::from_millis(250)),
        BackupFault::FailTransport,
    );
    let config = config(cluster.counted_addrs());
    let (rows, profile, attempts) = run(&cluster, &exchange(scan()), &config);

    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(
        profile.speculation,
        SpeculationCounters {
            speculative_tasks_launched: 1,
            speculative_tasks_won: 0,
        }
    );
    let failed_backups: Vec<_> = attempts
        .iter()
        .filter(|a| !a.committed && a.replay)
        .collect();
    assert_eq!(failed_backups.len(), 1);
    cluster.assert_released();
}

#[test]
fn primary_victory_cancels_stalled_backup() {
    let cluster = Cluster::start_with_backup_fault(
        Pace::Slow(Duration::from_millis(250)),
        BackupFault::Stall,
    );
    let config = config(cluster.counted_addrs());
    let (rows, profile, _) = run(&cluster, &exchange(scan()), &config);

    assert_eq!(values(&rows), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(
        profile.speculation,
        SpeculationCounters {
            speculative_tasks_launched: 1,
            speculative_tasks_won: 0,
        }
    );
    let cancelled_backups: usize = cluster
        .peers
        .iter()
        .enumerate()
        .filter(|&(index, _)| index != STRAGGLER)
        .map(|(_, peer)| peer.cancels.attempts.load(Ordering::Acquire))
        .sum();
    let cancelled_reads: usize = cluster
        .peers
        .iter()
        .enumerate()
        .filter(|&(index, _)| index != STRAGGLER)
        .map(|(_, peer)| peer.scan.cancelled_reads.load(Ordering::Acquire))
        .sum();
    assert_eq!(cancelled_backups, 1);
    assert_eq!(cancelled_reads, 1);
    assert_eq!(
        cluster.peers[STRAGGLER]
            .cancels
            .attempts
            .load(Ordering::Acquire),
        0
    );
    cluster.assert_released();
}
