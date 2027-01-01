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

use std::collections::HashMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_exec::config::ExecutionConfig;
use goose_exec::config::ExecutionMode;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::WorkerStorageProvider;

use super::Coordinator;
use super::WorkerNode;
use super::worker::handle_worker_request;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::start_listener;
use crate::planner::PhysicalPlan;

pub(super) struct PacedScan {
    pub(super) expected_tenant: goose_ir::TenantTag,
    expected_cap: Option<u32>,
    pub(super) source: MemoryTableSource,
    pub(super) reads: AtomicUsize,
    pub(super) started: mpsc::Sender<()>,
}
impl TableSource for PacedScan {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn encode_stage_source(
        &self,
        _filters: &[Expr],
    ) -> exn::Result<Option<Vec<u8>>, goose_vector::IoError> {
        Ok(Some(Vec::new()))
    }
    fn name(&self) -> &str {
        self.source.name()
    }
    fn schema(&self) -> &Schema {
        self.source.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.source.estimated_size_bytes()
    }
    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
        self.source.plan_morsels(req)
    }
    fn read_morsel(
        &self,
        m: &IoMorsel,
        b: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        assert_eq!(
            goose_exec::pool::MorselThreadPool::try_current()
                .expect("read_morsel runs on worker pool")
                .tenant(),
            &self.expected_tenant
        );
        if let Some(cap) = self.expected_cap {
            let limits = goose_vector::ScanByteBudget::current();
            assert_eq!(
                limits.read_limits().unwrap().max_inflight.unwrap().get(),
                cap
            );
        }
        if self.reads.fetch_add(1, Ordering::Relaxed) == 0 {
            self.started.send(()).unwrap();
        }
        std::thread::sleep(Duration::from_millis(3));
        self.source.read_morsel(m, b)
    }
}

pub(super) struct PacedStorage(pub(super) Arc<PacedScan>);
impl SinkRuntime for PacedStorage {
    fn new_run_id(&self) -> String {
        String::new()
    }
    fn staging_dir_for(&self, _target_path: &str, _run_id: &str) -> std::path::PathBuf {
        std::path::PathBuf::new()
    }
    fn validate_run_id(&self, _run_id: &str) -> exn::Result<(), goose_vector::IoError> {
        Ok(())
    }
    fn cleanup_staging_dir(&self, _staging_dir: &std::path::Path) {}
    fn open_driver_writer(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &Schema,
        _staging_dir: &std::path::Path,
        _worker_id: usize,
        _driver_id: usize,
    ) -> exn::Result<Box<dyn goose_vector::SinkDriverWriter>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn commit_sink_local(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &Schema,
        _staged_outcomes: &[Vec<u8>],
    ) -> exn::Result<goose_vector::SinkCommitInfo, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn commit_sink_distributed(
        &self,
        _spec: &goose_ir::SinkSpec,
        _input_schema: &Schema,
        _staging_dir: &std::path::Path,
        _worker_outcomes: &[(usize, Vec<u8>)],
    ) -> exn::Result<goose_vector::SinkCommitInfo, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
    fn encode_worker_outcomes(
        &self,
        _staged_outcomes: &[Vec<u8>],
    ) -> exn::Result<Vec<u8>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
}
impl WorkerStorageProvider for PacedStorage {
    fn decode_stage_source(
        &self,
        _name: &str,
        _schema: &Schema,
        _payload: &[u8],
        _credentials: Vec<goose_vector::WireGrantEntry>,
        _replay_off_owner: bool,
    ) -> exn::Result<Arc<dyn TableSource>, goose_vector::IoError> {
        Ok(Arc::clone(&self.0) as Arc<dyn TableSource>)
    }
    fn execute_compaction_task_json(
        &self,
        _task_json: &[u8],
    ) -> exn::Result<Vec<u8>, goose_vector::IoError> {
        exn::bail!(goose_vector::IoError::internal("unsupported"))
    }
}

#[test]
fn cancels_active_morsels_locally_and_clears_each_tcp_worker() {
    for mode in ["local", "in-process", "tcp"] {
        let tcp = mode == "tcp";
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(3)]).unwrap()],
        )
        .unwrap();
        let tenant = goose_ir::TenantTag::new("stage-test", 375).unwrap();
        let (started, rx) = mpsc::channel();
        let source = Arc::new(PacedScan {
            expected_tenant: tenant.clone(),
            expected_cap: None,
            source: MemoryTableSource::new("paced", schema.clone(), vec![batch; 256]),
            reads: 0.into(),
            started,
        });
        let catalog: HashMap<String, Arc<dyn TableSource>> =
            HashMap::from([("paced".into(), source.clone() as Arc<dyn TableSource>)]);
        let cfg = ExecutionConfig::default().with_num_drivers(1);
        let stop = Arc::new(AtomicBool::new(false));
        let mut wire = Vec::new();
        let mut workers = Vec::new();
        let mut addrs = Vec::new();
        let mut counts = Vec::new();
        let mut clears = Vec::new();
        if tcp {
            for _ in 0..2 {
                let worker = WorkerNode::start_with_storage(
                    "127.0.0.1:0",
                    cfg.clone(),
                    Arc::new(PacedStorage(Arc::clone(&source))),
                )
                .unwrap();
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                addrs.push(listener.local_addr().unwrap().to_string());
                let count = Arc::new(AtomicUsize::new(0));
                counts.push(count.clone());
                let cleared = Arc::new(AtomicUsize::new(0));
                clears.push(cleared.clone());
                let state = worker.state().clone();
                let shutdown = stop.clone();
                wire.push(
                    start_listener(listener, stop.clone(), false, move |msg| {
                        match &msg {
                            WireMessage::CancelJob { .. } => {
                                count.fetch_add(1, Ordering::Relaxed);
                            }
                            WireMessage::ClearJob { .. } => {
                                cleared.fetch_add(1, Ordering::Relaxed);
                            }
                            _ => {}
                        }
                        handle_worker_request(msg, &state, &shutdown)
                    })
                    .unwrap(),
                );
                workers.push(worker);
            }
        }
        let cfg = cfg.with_tenant(tenant);
        let cfg = if tcp {
            cfg.with_execution_mode(ExecutionMode::DistributedTcp {
                worker_addrs: addrs,
            })
        } else if mode == "in-process" {
            cfg.with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 })
        } else {
            cfg
        };
        let flag = Arc::new(AtomicBool::new(false));
        let cancel = flag.clone();
        let signal = std::thread::spawn(move || {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
            cancel.store(true, Ordering::Release)
        });
        let result = Coordinator::default().execute_plan_cancellable(
            &PhysicalPlan::Scan {
                spec: TableScanSpec::new("paced", schema),
            },
            &cfg,
            &catalog,
            Some(flag),
        );
        signal.join().unwrap();
        assert_eq!(result.unwrap_err().message, "Job cancelled");
        assert!(source.reads.load(Ordering::Relaxed) < 256);
        assert!(counts.iter().all(|c| c.load(Ordering::Acquire) > 0));
        // A worker recruited after the CancelJob broadcast never sees it, so every
        // opened worker must still receive ClearJob once the job has stopped.
        assert!(clears.iter().all(|c| c.load(Ordering::Acquire) > 0));
        stop.store(true, Ordering::Release);
        for h in wire {
            h.thread().unpark();
            h.join().unwrap();
        }
    }
}

#[test]
fn prepared_pipeline_reads_with_the_registered_job_limit() {
    use crate::distributed::protocol::EncodedStageScan;
    use crate::distributed::transport::send_rpc;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let data = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap()],
    )
    .unwrap();
    let (started, _observed) = mpsc::channel();
    let scan = Arc::new(PacedScan {
        expected_tenant: Default::default(),
        expected_cap: Some(1),
        source: MemoryTableSource::new("input", schema.clone(), vec![data]),
        reads: 0.into(),
        started,
    });
    let worker = WorkerNode::start_with_storage(
        "127.0.0.1:0",
        ExecutionConfig::default(),
        Arc::new(PacedStorage(scan.clone())),
    )
    .unwrap();
    let rpc = |msg| send_rpc(&worker.addr(), &msg).unwrap();
    let job_id = 17;
    let stage_id = super::PREPARED_STAGE | 1;
    assert!(matches!(
        rpc(WireMessage::OpenJob {
            profile_shuffle: false,
            scan_credit: None,
            job_id,
            read_limits: goose_vector::ReadLimits {
                max_inflight: std::num::NonZeroU32::new(1),
                ..Default::default()
            }
        }),
        WireMessage::Ack
    ));
    assert!(matches!(
        rpc(WireMessage::PreparePipelineStage {
            job_id,
            stage_id,
            reserve: true,
            tenant: Default::default(),
            deadline: Default::default()
        }),
        WireMessage::Pong { .. }
    ));
    let reply = rpc(WireMessage::RunStage {
        stage: goose_distributed::protocol::StageEnvelope {
            job_id,
            stage_id,
            worker_id: 0,
            num_workers: 1,
            plan: Arc::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("input", schema.clone()),
            }),
            stage_scans: vec![EncodedStageScan {
                table_name: "input".into(),
                schema,
                kind_tag: goose_vector::STAGE_SOURCE_KIND_IO,
                payload: Arc::default(),
                credentials: Vec::new(),
            }],
            incoming_shuffle: None,
            incoming_object_store_exchanges: Vec::new(),
            incoming_exchanges: Vec::new(),
            memory_limit_bytes: None,
            deadline: Default::default(),
            tenant: Default::default(),
            max_scan_bytes: None,
            split_policy: None,
        },
        outgoing: None,
        stream_results: false,
        attempt: None,
        query_deadline: Default::default(),
    });
    assert!(matches!(reply, WireMessage::StageResult { .. }));
    assert_eq!(scan.reads.load(Ordering::Relaxed), 1);
}

/// A table whose stage descriptor fails on the coordinator once a sibling stage is running.
struct FailsAfterSiblingStarts {
    source: MemoryTableSource,
    sibling_started: parking_lot::Mutex<mpsc::Receiver<()>>,
}
impl TableSource for FailsAfterSiblingStarts {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn encode_stage_source(
        &self,
        _filters: &[Expr],
    ) -> exn::Result<Option<Vec<u8>>, goose_vector::IoError> {
        let _ = self
            .sibling_started
            .lock()
            .recv_timeout(Duration::from_secs(5));
        exn::bail!(goose_vector::IoError::internal(
            "injected stage descriptor failure"
        ))
    }
    fn name(&self) -> &str {
        self.source.name()
    }
    fn schema(&self) -> &Schema {
        self.source.schema()
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.source.estimated_size_bytes()
    }
    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
        self.source.plan_morsels(req)
    }
    fn read_morsel(
        &self,
        m: &IoMorsel,
        b: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        self.source.read_morsel(m, b)
    }
}

#[test]
fn coordinator_stage_failure_cancels_running_sibling_stages() {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(3)]).unwrap()],
    )
    .unwrap();
    let (started, sibling_started) = mpsc::channel();
    let morsels = 1_024;
    let paced = Arc::new(PacedScan {
        expected_tenant: Default::default(),
        expected_cap: None,
        source: MemoryTableSource::new("paced", schema.clone(), vec![batch.clone(); morsels]),
        reads: 0.into(),
        started,
    });
    let broken = Arc::new(FailsAfterSiblingStarts {
        source: MemoryTableSource::new("broken", schema.clone(), vec![batch]),
        sibling_started: parking_lot::Mutex::new(sibling_started),
    });
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("paced".into(), paced.clone() as Arc<dyn TableSource>),
        ("broken".into(), broken as Arc<dyn TableSource>),
    ]);
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    let stop = Arc::new(AtomicBool::new(false));
    let mut wire = Vec::new();
    let mut workers = Vec::new();
    let mut addrs = Vec::new();
    let mut cancels = Vec::new();
    for _ in 0..2 {
        let worker = WorkerNode::start_with_storage(
            "127.0.0.1:0",
            cfg.clone(),
            Arc::new(PacedStorage(Arc::clone(&paced))),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        addrs.push(listener.local_addr().unwrap().to_string());
        let count = Arc::new(AtomicUsize::new(0));
        cancels.push(count.clone());
        let state = worker.state().clone();
        let shutdown = stop.clone();
        wire.push(
            start_listener(listener, stop.clone(), false, move |msg| {
                if matches!(msg, WireMessage::CancelJob { .. }) {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                handle_worker_request(msg, &state, &shutdown)
            })
            .unwrap(),
        );
        workers.push(worker);
    }
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: addrs,
    });
    let branch = |table: &str| PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(table, schema.clone()),
        }),
        partitioning: goose_ir::Partitioning::Single,
    };
    let plan = PhysicalPlan::Union {
        inputs: vec![branch("paced"), branch("broken")],
        schema: schema.clone(),
    };
    let err = Coordinator::default()
        .execute_plan_cancellable(&plan, &cfg, &catalog, None)
        .unwrap_err();
    assert!(err.message.contains("injected"), "{err:?}");
    let reads = paced.reads.load(Ordering::Relaxed);
    assert!(
        reads > 0,
        "the sibling stage was running when the failure occurred"
    );
    // The failure must stop the running sibling on the workers instead of waiting for it.
    assert!(reads < morsels, "sibling stage ran to completion");
    assert!(cancels.iter().all(|c| c.load(Ordering::Acquire) > 0));
    stop.store(true, Ordering::Release);
    for h in wire {
        h.thread().unpark();
        h.join().unwrap();
    }
}
