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

use std::net::TcpListener;
use std::sync::mpsc::sync_channel;

use goose_distributed::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::*;

#[test]
fn root_decode_releases_network_bytes_before_delivering_and_skips_empty_batches() {
    struct Network(Vec<u8>, Arc<AtomicBool>);
    impl AsRef<[u8]> for Network {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    impl Drop for Network {
        fn drop(&mut self) {
            self.1.store(true, Ordering::Release);
        }
    }
    let released = Arc::new(AtomicBool::new(false));
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let data = RowVector::new(
        schema,
        vec![Vector::new_constant(ScalarValue::Int64(3), 128)],
    )
    .unwrap();
    let bytes = goose_vector::encode_row_vector_chunk(&[data.slice(0, 0), data]);
    let owner = ChunkPayload::from_owner(Network(bytes, released.clone()));
    let sink: RootOutput = Arc::new(move |batch| {
        assert!(released.load(Ordering::Acquire));
        assert_eq!(batch.active_rows(), 128);
        Ok(())
    });
    let pool = MemoryPool::new(16 << 20);
    deliver(&sink, pool.clone(), owner).unwrap();
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn malformed_root_credit_closes_the_writer_before_its_terminal_frame() {
    use std::io::Read;
    use std::io::Write;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut consumer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (worker, _) = listener.accept().unwrap();
    let producer = std::thread::spawn(move || {
        let mut terminal = worker.try_clone().unwrap();
        let sink = sender(
            ResultChannel::Tcp(worker),
            Arc::default(),
            MemoryPool::new(1 << 20),
        );
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch =
            RowVector::new(schema, vec![Vector::new_constant(ScalarValue::Int64(7), 1)]).unwrap();
        let error = sink(batch).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
        assert!(
            write_frame(
                &mut terminal,
                &WireMessage::error(error.code, error.message.clone())
            )
            .is_err()
        );
    });
    assert!(matches!(
        read_frame_bounded(&mut consumer, 1 << 20, Duration::from_secs(3)).unwrap(),
        WireMessage::StageResultBatch { .. }
    ));
    // A credit frame has one byte of payload. Leave a partial two-byte
    // control frame in the socket and verify the failed lane sends nothing.
    consumer.write_all(&[2, 0, 0, 0, 77]).unwrap();
    producer.join().unwrap();
    let read = consumer.read(&mut [0]);
    assert!(
        matches!(read, Ok(0)) || read.is_err_and(|e| e.kind() == io::ErrorKind::ConnectionReset)
    );
}

#[test]
fn root_credit_is_returned_by_the_consumer_and_stop_wakes_the_worker() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut consumer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (worker, _) = listener.accept().unwrap();
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    let (sent, completed) = sync_channel(1);
    let producer = std::thread::spawn(move || {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch = RowVector::new(
            schema,
            vec![Vector::new_constant(ScalarValue::Int64(7), 32)],
        )
        .unwrap();
        let send = sender(ResultChannel::Tcp(worker), flag, MemoryPool::new(1 << 20));
        send(batch.clone()).unwrap();
        sent.send(()).unwrap();
        send(batch).unwrap_err().code
    });
    let next = |socket: &mut TcpStream| {
        assert!(matches!(
            read_frame_bounded(socket, 1 << 20, Duration::from_secs(3)).unwrap(),
            WireMessage::StageResultBatch { .. }
        ));
    };
    next(&mut consumer);
    assert!(completed.try_recv().is_err());
    write_frame(&mut consumer, &WireMessage::ResultCredit).unwrap();
    completed.recv_timeout(Duration::from_secs(3)).unwrap();
    next(&mut consumer);
    write_frame(&mut consumer, &WireMessage::StopResultStream).unwrap();
    assert_eq!(producer.join().unwrap(), goose_ir::ErrorCode::Cancelled);
    assert!(cancelled.load(Ordering::Acquire));
}
