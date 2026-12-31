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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::MemoryPool;
use goose_exec::distributed::WorkerNode;
use goose_exec::distributed::partition_store::ExchangeDirectory;
use goose_exec::distributed::protocol::ScanCreditEndpoint;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::pull_stream::PullShuffleConfig;
use goose_exec::distributed::pull_stream::PullShuffleStream;
use goose_exec::distributed::result_stream::ResultPartitionPager;
use goose_exec::distributed::transport::DataLaneShuffleFetcher;
use goose_exec::distributed::transport::TUNNEL_FRAME_REQUEST;
use goose_exec::distributed::transport::decode_tunnel_frame;
use goose_exec::distributed::transport::encode_tunnel_frame;
use goose_exec::engine::ExchangeBatchStream;
use goose_exec::test_utils::distributed::WorkerNodeTestExt;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVectorChunkEncoder;

use crate::rows;

fn chunk(worker: &WorkerNode) -> ExchangeDirectory {
    let writer = worker
        .partition_store()
        .begin_attempt(1, 1, 0, 1, None, Arc::default())
        .unwrap();
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = rows::make_batch(&schema, vec![vec![ScalarValue::Int64(1); 64]]);
    let mut encoder = RowVectorChunkEncoder::default();
    for _ in 0..3 {
        encoder.try_push(&batch).unwrap();
    }
    writer
        .append_wire(0, Arc::new(encoder.finish_maybe_compressed(false)))
        .unwrap();
    writer.add_rows(192);
    ExchangeDirectory::from_tables(1, 1, vec![(worker.addr(), writer.seal().unwrap())]).unwrap()
}

#[test]
fn decoded_tail_releases_charge_per_batch() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let pool = MemoryPool::new(16 << 20);
    let stream = PullShuffleStream::new(
        1,
        chunk(&worker).plan_worker_slices(&[0], 0, false),
        pool.clone(),
        DataLaneShuffleFetcher::new(None, None),
        None,
        Arc::default(),
        PullShuffleConfig::for_pool(&pool, 0, false),
    );
    let next = || {
        assert_eq!(stream.next_batch().unwrap().unwrap().num_rows, 64);
        pool.reserved_bytes()
    };
    let two = next();
    let one = next();
    assert!(two > one && one > 0, "{two}, {one}");
    assert_eq!(next(), 0);
}

#[test]
fn cancelled_pager_rejects_carry() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let pool = MemoryPool::new(16 << 20);
    let cancelled = Arc::new(AtomicBool::new(false));
    let pager = ResultPartitionPager::open(
        1,
        &chunk(&worker),
        pool.clone(),
        DataLaneShuffleFetcher::new(None, None),
        None,
        cancelled.clone(),
        PullShuffleConfig::for_pool(&pool, 0, false),
    );
    assert_eq!(pager.next_page(1).unwrap()[0].num_rows, 1);
    cancelled.store(true, Ordering::Release);
    assert_eq!(pager.next_page(1).unwrap_err().code, ErrorCode::Cancelled);
}

#[test]
fn disconnect_clears_only_owned_jobs() {
    let worker = WorkerNode::start("127.0.0.1:0", ExecutionConfig::default()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let tunnel = || {
        let tx = tx.clone();
        worker.tunnel_dispatcher(Arc::new(move |frame| tx.send(frame).is_ok()))
    };
    let old = tunnel();
    let new = tunnel();
    let open = |dispatcher: &goose_exec::distributed::WorkerTunnelDispatcher, job_id| {
        let msg = WireMessage::OpenJob {
            required_udfs: vec![],
            job_id,
            scan_credit: Some((
                worker.addr(),
                ScanCreditEndpoint {
                    addr: worker.addr(),
                    instance: 1,
                },
            )),
            read_limits: Default::default(),
            profile_shuffle: false,
        };
        dispatcher
            .dispatch_frame(&encode_tunnel_frame(1, TUNNEL_FRAME_REQUEST, &msg.encode()))
            .unwrap();
        let reply = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(
            WireMessage::decode(decode_tunnel_frame(&reply).unwrap().2).unwrap(),
            WireMessage::Ack
        ));
    };
    let store = worker.partition_store();
    for id in [1, 2] {
        open(&old, id);
        store
            .begin_attempt(id, 1, 0, 1, None, Arc::default())
            .unwrap()
            .seal()
            .unwrap();
    }
    open(&new, 2);
    let inbox = &worker.state().inbox;
    let flag = inbox.flag(1).unwrap();
    assert!(inbox.scan_charge(1).is_some());
    old.close();
    assert!(flag.load(Ordering::Acquire));
    assert!(inbox.static_progress(1).is_none());
    assert!(inbox.scan_charge(2).is_some());
    assert!(!store.has_attempt(1, 1));
    assert!(store.has_attempt(2, 1));
    new.close();
    assert!(!store.has_attempt(2, 1));
}
