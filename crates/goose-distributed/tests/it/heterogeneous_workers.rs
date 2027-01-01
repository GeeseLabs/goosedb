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

use std::sync::Arc;

use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::StreamingParquetWriter;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::common::TestDir;
use crate::common::make_batch;

#[test]
fn heterogeneous_parquet_workers_enumerate_identical_splits() {
    use goose_distributed::Coordinator;
    use goose_distributed::protocol::EncodedStageScan;
    use goose_distributed::protocol::WireMessage;
    use goose_distributed::transport::send_rpc;
    use goose_exec::PhysicalPlan;

    let dir = TestDir::new("split_policy");
    let path = dir.path().join("wide.parquet");
    let schema = Schema::new(
        (0..32)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, false))
            .collect(),
    );
    let mut writer = StreamingParquetWriter::new(&path, &schema, 8_192).unwrap();
    const ROWS: i64 = 24_576;
    for start in (0..ROWS).step_by(4_096) {
        let ids: Vec<_> = (start..start + 4_096).map(ScalarValue::Int64).collect();
        writer
            .write_batch(&make_batch(&schema, vec![ids; 32]))
            .unwrap();
    }
    writer.finish().unwrap();
    let source = Arc::new(goose_io::ParquetTableSource::open("wide", vec![path]).unwrap());
    let catalog: std::collections::HashMap<String, Arc<dyn goose_io::TableSource>> = [(
        "wide".into(),
        Arc::clone(&source) as Arc<dyn goose_io::TableSource>,
    )]
    .into_iter()
    .collect();
    let scan = EncodedStageScan {
        table_name: "wide".into(),
        schema: schema.clone(),
        kind_tag: goose_vector::STAGE_SOURCE_KIND_IO,
        payload: source.encode_stage_source(&[]).unwrap().unwrap().into(),
        credentials: vec![],
    };
    let plan = PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec {
            table_name: "wide".into(),
            schema,
            projection: None,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: vec![],
            key_sets: Vec::new(),
            limit: None,
        },
    };
    let mut workers: Vec<_> = [(2, 64, 1024), (8, 512, 5000)]
        .into_iter()
        .map(|(drivers, mib, morsel)| {
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                ExecutionConfig::default()
                    .with_num_drivers(drivers)
                    .with_memory_limit_bytes(Some(mib << 20))
                    .with_morsel_size(morsel),
                goose_lakehouse::io_storage_provider(),
            )
            .unwrap()
        })
        .collect();
    let addrs: Vec<_> = workers.iter().map(WorkerNode::addr).collect();
    let config = ExecutionConfig::default()
        .with_num_drivers(3)
        .with_morsel_size(2048)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        });
    let verify = |batches: Vec<RowVector>| {
        let mut ids = Vec::new();
        for batch in batches {
            let compact = batch.compact();
            for i in 0..compact.num_rows {
                let ScalarValue::Int64(id) = compact.column(0).get_scalar(i) else {
                    panic!("expected integer ID")
                };
                ids.push(id);
            }
        }
        ids.sort_unstable();
        assert_eq!(ids, (0..ROWS).collect::<Vec<_>>());
    };

    let mut shards = Vec::new();
    for (worker_id, addr) in addrs.iter().enumerate() {
        let job_id = 1;
        send_rpc(
            addr,
            &WireMessage::OpenJob {
                profile_shuffle: false,
                scan_credit: None,
                job_id,
                read_limits: Default::default(),
            },
        )
        .unwrap();
        let result = send_rpc(
            addr,
            &WireMessage::RunStage {
                stage: goose_distributed::protocol::StageEnvelope {
                    job_id,
                    stage_id: 1,
                    worker_id,
                    num_workers: addrs.len(),
                    plan: Arc::new(plan.clone()),
                    stage_scans: vec![scan.clone()],
                    incoming_shuffle: None,
                    incoming_object_store_exchanges: vec![],
                    incoming_exchanges: vec![],
                    memory_limit_bytes: None,
                    deadline: Default::default(),
                    tenant: goose_ir::TenantTag::default(),
                    max_scan_bytes: None,
                    split_policy: Some(config.stage_split_policy(addrs.len())),
                },
                stream_results: false,
                attempt: None,
                outgoing: None,
                query_deadline: Default::default(),
            },
        )
        .unwrap();
        let WireMessage::StageResult { batches_bytes, .. } = result else {
            panic!("unexpected response {result:?}")
        };
        shards.extend(goose_distributed::decode_wire_chunk(&batches_bytes).unwrap());
        send_rpc(addr, &WireMessage::ClearJob { job_id }).unwrap();
    }
    verify(shards);

    let coordinator = Coordinator::default();
    verify(
        coordinator
            .execute_plan(&plan, &config, &catalog)
            .unwrap()
            .0,
    );
    // The real worker connection must emit through the callback and finish with
    // a profile and no materialized root rows, including heterogeneous shards.
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = captured.clone();
    let output: goose_exec::engine::RootOutput = Arc::new(move |batch| {
        assert!(batch.num_rows <= 16 << 10);
        sink.lock().unwrap().push(batch);
        Ok(())
    });
    for budget in [None, Some(16 << 20)] {
        let config = config.clone().with_memory_limit_bytes(budget);
        let (tail, profile) = coordinator
            .execute_plan_with_options(
                &plan,
                &config,
                &catalog,
                goose_distributed::cluster::ExecuteOptions {
                    output: Some(&output),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(tail.is_empty());
        assert!(profile.root.is_some());
        verify(std::mem::take(&mut *captured.lock().unwrap()));
    }
    let gathered = PhysicalPlan::Exchange {
        input: Box::new(plan),
        partitioning: goose_ir::Partitioning::Single,
    };
    for fetch in [0, 17] {
        let limited = PhysicalPlan::Limit {
            input: Box::new(gathered.clone()),
            skip: 0,
            fetch: Some(fetch),
        };
        let (tail, profile) = coordinator
            .execute_plan_with_options(
                &limited,
                &config,
                &catalog,
                goose_distributed::cluster::ExecuteOptions {
                    output: Some(&output),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(tail.is_empty());
        assert!(profile.root.is_some());
        let rows = std::mem::take(&mut *captured.lock().unwrap())
            .iter()
            .map(|b| b.active_rows())
            .sum::<usize>();
        assert_eq!(rows, fetch);
        assert!(workers.iter().all(|worker| worker.active_tasks() == 0));
    }
    for worker in &mut workers {
        worker.stop();
    }
}
