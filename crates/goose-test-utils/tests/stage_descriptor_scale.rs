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

//! A `.goose` stage request stays small however many stripes the table holds, and the workers
//! of a stage share one plan and one scan descriptor.

use std::path::Path;
use std::sync::Arc;

use goose_distributed::WorkerNode;
use goose_distributed::protocol::EncodedStageScan;
use goose_distributed::protocol::WireMessage;
use goose_distributed::test_utils::ext::*;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::GooseFileWriter;
use goose_lakehouse::GooseTableSource;
use goose_lakehouse::GooseWriteOptions;
use goose_session::SessionContext;
use goose_test_utils::fixtures::row_batch;

const STRIPE_ROWS: i64 = 4;
const WORKERS: usize = 20;
const MAX_PAYLOAD_BYTES_PER_FILE: usize = 4 << 10;

/// Sixteen columns: a sorted key, the stripe's parity, a nullable string and 13 integers.
fn schema() -> Schema {
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("parity", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
    ];
    fields.extend((0..13).map(|i| Field::new(format!("m{i}"), DataType::Int64, false)));
    Schema::new(fields)
}

/// Writes `stripes` stripes whose keys start at `first_id`.
fn write_table(path: &Path, first_id: i64, stripes: i64) {
    let schema = schema();
    let mut writer = GooseFileWriter::create(
        path,
        &schema,
        GooseWriteOptions {
            stripe_rows: Some(STRIPE_ROWS as usize),
            ..Default::default()
        },
    )
    .unwrap();
    for stripe in 0..stripes {
        let ids: Vec<i64> = (0..STRIPE_ROWS)
            .map(|row| first_id + stripe * STRIPE_ROWS + row)
            .collect();
        let ints = |f: &dyn Fn(i64) -> i64| ids.iter().map(|&i| ScalarValue::Int64(f(i))).collect();
        let mut columns: Vec<Vec<ScalarValue>> = vec![ints(&|i| i), ints(&|_| stripe % 2)];
        columns.push(
            ids.iter()
                .map(|i| match i % 7 {
                    0 => ScalarValue::Null(DataType::Utf8),
                    _ => ScalarValue::Utf8(format!("note-{}", i % 11)),
                })
                .collect(),
        );
        columns.extend((0..13).map(|m| ints(&|i| (i * 31 + m) % 1_009)));
        writer.write_batch(&row_batch(&schema, &columns)).unwrap();
    }
    writer.finish().unwrap();
}

fn open(paths: &[&Path]) -> GooseTableSource {
    let locations = paths
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .collect();
    GooseTableSource::open_locations("events", locations, Default::default()).unwrap()
}

fn payload(source: &GooseTableSource, filters: &[Expr]) -> Vec<u8> {
    source.encode_stage_source(filters).unwrap().unwrap()
}

#[test]
fn goose_stage_payload_does_not_grow_with_stripes() {
    let dir = tempfile::tempdir().unwrap();
    let (small, large) = (dir.path().join("a.goose"), dir.path().join("b.goose"));
    write_table(&small, 0, 20);
    write_table(&large, 0, 2_000);
    let (small, large) = (open(&[&small]), open(&[&large]));
    let morsels = large
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1_024))
        .unwrap()
        .0;
    assert!(morsels.len() >= 2_000);

    // An unfiltered descriptor differs only in the digits of the file's length and checksum.
    let (few, many) = (payload(&small, &[]), payload(&large, &[]));
    assert!(many.len() < MAX_PAYLOAD_BYTES_PER_FILE, "{}", many.len());
    assert!(many.len().abs_diff(few.len()) < 32);

    // The parity filter keeps every other stripe, the most ranges a table can have.
    let alternate = payload(&large, &[col("parity").eq(lit(1_i64))]);
    assert!(
        alternate.len() < MAX_PAYLOAD_BYTES_PER_FILE,
        "{}",
        alternate.len()
    );
}

#[test]
fn workers_of_a_stage_share_one_plan_and_scan_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.goose");
    write_table(&path, 0, 2_000);
    let source = open(&[&path]);
    let shared_payload: Arc<[u8]> = payload(&source, &[]).into();
    let shared_plan = Arc::new(PhysicalPlan::Scan {
        spec: TableScanSpec::new("events", schema()),
    });
    let template = WireMessage::RunStage {
        stage: goose_distributed::protocol::StageEnvelope {
            job_id: 1,
            stage_id: 1,
            worker_id: 0,
            num_workers: WORKERS,
            plan: Arc::clone(&shared_plan),
            stage_scans: vec![EncodedStageScan {
                table_name: "events".into(),
                schema: schema(),
                kind_tag: goose_vector::STAGE_SOURCE_KIND_IO,
                payload: Arc::clone(&shared_payload),
                credentials: vec![],
            }],
            incoming_shuffle: None,
            incoming_object_store_exchanges: vec![],
            incoming_exchanges: vec![],
            split_policy: None,
            memory_limit_bytes: None,
            deadline: Default::default(),
            max_scan_bytes: None,
            tenant: Default::default(),
        },
        stream_results: false,
        attempt: None,
        outgoing: None,
        query_deadline: Default::default(),
    };
    let requests: Vec<_> = (0..WORKERS)
        .map(|worker| {
            let mut request = template.clone();
            if let WireMessage::RunStage { stage, .. } = &mut request {
                stage.worker_id = worker;
            }
            request
        })
        .collect();
    for (worker, request) in requests.iter().enumerate() {
        let WireMessage::RunStage { stage, .. } = request else {
            unreachable!()
        };
        assert!(Arc::ptr_eq(&stage.plan, &shared_plan));
        assert!(Arc::ptr_eq(&stage.stage_scans[0].payload, &shared_payload));

        // The socket write borrows the descriptor instead of copying it into the frame.
        let (owned, shared) = request.payload_parts();
        assert_eq!(shared[0].as_ptr(), shared_payload.as_ptr());
        assert_eq!(shared[0].len(), shared_payload.len());
        assert!(owned.len() < MAX_PAYLOAD_BYTES_PER_FILE, "{}", owned.len());

        let frame = request.encode();
        let sent: usize = shared.iter().map(|part| part.len()).sum();
        assert_eq!(frame.len(), owned.len() + sent);
        let WireMessage::RunStage { stage, .. } = WireMessage::decode(&frame).unwrap() else {
            panic!("expected a stage request")
        };
        assert_eq!(stage.worker_id, worker);
        assert_eq!(stage.stage_scans[0].payload, shared_payload);
    }

    let frame = template.encode();
    for end in 0..frame.len() {
        let error = WireMessage::decode(&frame[..end]).unwrap_err();
        assert_eq!(error.code, ErrorCode::DataCorruption, "{end}");
    }
    // A control frame has no room for scan payloads, so it cannot carry a stage request.
    let mut unframed = frame;
    unframed[0] = b'R';
    assert!(WireMessage::decode(&unframed).is_err());
}

fn sorted_rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let physical = ctx.physical_query_plan(&optimized).unwrap();
    let (batches, _) = ctx.execute_physical(&physical).unwrap();
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|row| format!("{:?}", batch.get_row(row)))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort_unstable();
    rows
}

#[test]
fn distributed_goose_scans_return_the_rows_of_local_scans() {
    let dir = tempfile::tempdir().unwrap();
    let paths = ["a.goose", "b.goose", "c.goose"].map(|name| dir.path().join(name));
    let first_ids = [0, 8_000, 9_000];
    for ((path, first_id), stripes) in paths.iter().zip(first_ids).zip([2_000, 50, 1]) {
        write_table(path, first_id, stripes);
    }
    let source: Arc<GooseTableSource> = Arc::new(open(&paths.each_ref().map(|p| p.as_path())));
    let workers: Vec<_> = (0..4)
        .map(|_| {
            WorkerNode::start_with_storage(
                "127.0.0.1:0",
                ExecutionConfig::default().with_num_drivers(2),
                goose_lakehouse::io_storage_provider(),
            )
            .unwrap()
        })
        .collect();
    let context = |mode| {
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_execution_mode(mode);
        let mut ctx = SessionContext::with_config(config);
        ctx.register_table("events", Arc::clone(&source) as Arc<dyn TableSource>);
        ctx
    };
    let local = context(ExecutionMode::Local);
    let cluster = context(ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
    });
    for (sql, rows) in [
        ("SELECT * FROM events", 8_204),
        // One range, scattered ranges, and more ranges than a descriptor lists.
        (
            "SELECT m3, id FROM events WHERE id BETWEEN 4001 AND 4022",
            22,
        ),
        (
            "SELECT id, note FROM events WHERE id IN (3, 4000, 7999, 8100, 9002)",
            5,
        ),
        ("SELECT id, m12 FROM events WHERE parity = 1", 4_100),
        // Every stripe of some files, then of all files, is pruned.
        ("SELECT id FROM events WHERE id >= 9001", 3),
        ("SELECT id, note FROM events WHERE id < 0", 0),
        ("SELECT COUNT(*), SUM(m0) FROM events WHERE id < 0", 1),
        (
            "SELECT note, COUNT(*), SUM(m1), MIN(id), MAX(id) FROM events \
             WHERE parity = 0 OR note IS NULL GROUP BY note",
            12,
        ),
        // Two scans of one table with different filters share an unpruned descriptor.
        (
            "SELECT a.id, b.m2 FROM events a JOIN events b ON a.id = b.id \
             WHERE a.id < 100 AND b.parity = 1",
            48,
        ),
        // The small side's keys prune the large side at run time.
        (
            "SELECT e.id, e.m5 FROM events e \
             JOIN (SELECT id FROM events WHERE id IN (17, 5001, 8111)) k ON e.id = k.id",
            3,
        ),
        ("SELECT id FROM events ORDER BY id DESC LIMIT 7", 7),
    ] {
        let expected = sorted_rows(&local, sql);
        assert_eq!(expected.len(), rows, "{sql}");
        assert_eq!(sorted_rows(&cluster, sql), expected, "{sql}");
    }
}
