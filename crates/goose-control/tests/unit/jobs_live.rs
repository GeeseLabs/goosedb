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

use std::io;
use std::sync::Arc;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use goose_control::jobs::format::Format;
use goose_control::jobs::live::*;
use goose_ir::Schema;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn encoder_failure_precedes_terminal_publication() {
    let stream = Arc::new(LiveArrow::new(
        goose_ir::GlobalContext::builder_from_host().build(),
        Arc::default(),
    ));
    assert!(matches!(stream.attach(Format::Arrow), Attachment::Pending));
    assert!(stream.may_retry());
    let encoder = stream.clone();
    let encoded = Arc::new(ManualResetEvent::default());
    let ready = encoded.clone();
    let run = std::thread::spawn(move || {
        encoder
            .start_empty(&Schema::new(vec![goose_ir::Field::new(
                "n",
                goose_ir::DataType::Int64,
                false,
            )]))
            .unwrap();
        ready.set();
    });
    stream.wait(Duration::from_secs(2)).await;
    assert!(!stream.may_retry());
    let Attachment::Attached(mut reader, guard) = stream.attach(Format::Arrow) else {
        panic!("schema should be ready")
    };
    loop {
        tokio::select! {
            ()=encoded.wait()=>break,
            chunk=reader.recv()=>{chunk.unwrap().unwrap();}
        }
    }
    run.join().unwrap();
    // Disconnect only the byte receiver. This forces the EOS write itself
    // to report failure independently of a cancellation flag.
    drop(reader);
    let encoder = stream.clone();
    assert!(
        std::thread::spawn(move || encoder.finish_encoder())
            .join()
            .unwrap()
            .is_err()
    );
    stream.publish(false);
    assert!(!guard.complete());
    assert!(matches!(stream.attach(Format::Arrow), Attachment::Closed));
}

#[test]
fn blocking_send_packet_returns_broken_pipe_when_runtime_shuts_down() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let handle = rt.handle().clone();
    let (send, _recv) = asyncband::mpsc::bounded(1);
    // Fill capacity=1 so the next send must park on the runtime.
    send.try_send(Ok(ResultChunk::Data(vec![1]))).unwrap();
    drop(rt);
    let err = blocking_send_packet(&handle, &send, Ok(ResultChunk::Data(vec![2])))
        .expect_err("shut-down runtime must immediately drop oneshot sender and fail");
    assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
}
