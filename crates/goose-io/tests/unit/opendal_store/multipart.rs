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

use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::mpsc;
use goose_io::IoGlobalContext;
use goose_io::test_utils::global::IoGlobalContextTestExt;
use goose_io::test_utils::opendal_store::OpenDalObjectStoreTestExt;
use goose_io::test_utils::shuffle_store::OpenDalShuffleStore;
use goose_io::test_utils::shuffle_store::OpenDalShuffleStoreTestExt;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleStore;
use tokio::time::Instant;

fn interrupt_upload(completion_stalled: Option<mpsc::UnboundedSender<()>>) {
    let stall_part = completion_stalled.is_none();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let credentials = super::fixture_s3(format!("http://{}", listener.local_addr().unwrap()))
        .credentials_ref()
        .clone();
    let cancel = Arc::new(AtomicBool::new(false));
    let store = OpenDalShuffleStore::open("s3://fixture-bucket/shuffle", credentials)
        .unwrap()
        .with_cancellation(Some(cancel.clone()));
    listener.set_nonblocking(true).unwrap();
    let peer = std::thread::spawn(move || {
        let start = Instant::now();
        let mut stalled = None;
        let mut abort_start = None;
        loop {
            let (mut s, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        && start.elapsed() < Duration::from_secs(30) =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(e) => panic!(
                    "missing multipart request (stalled={}, abort started={}): {e}",
                    stalled.is_some(),
                    abort_start.is_some()
                ),
            };
            s.set_nonblocking(false).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut r = BufReader::new(&mut s);
            let headers = super::read_headers(&mut r);
            let line = headers.lines().next().unwrap();
            let len = content_length(&headers);
            std::io::copy(&mut r.take(len), &mut std::io::sink()).unwrap();
            let (status, extras, body) = if line.starts_with("DELETE ") {
                assert!(stalled.is_some() && line.contains("uploadId=fixture"));
                if let Some(t) = abort_start {
                    assert!(Instant::now().duration_since(t) >= Duration::from_millis(950));
                    write!(
                        s,
                        "HTTP/1.1 204 No Content\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                    )
                    .unwrap();
                    break;
                }
                abort_start = Some(Instant::now());
                (
                    "503 Service Unavailable",
                    "Retry-After: 1\r\n",
                    "<Error><Code>SlowDown</Code></Error>",
                )
            } else if line.starts_with("POST ") && line.contains("?uploads") {
                (
                    "200 OK",
                    "",
                    "<InitiateMultipartUploadResult><UploadId>fixture</UploadId></InitiateMultipartUploadResult>",
                )
            } else if line.starts_with("PUT ") && !stall_part {
                ("200 OK", "ETag: \"fixture\"\r\n", "")
            } else {
                assert!(
                    stalled.is_none() && line.contains("uploadId=fixture"),
                    "{line}"
                );
                if let Some(notify) = &completion_stalled {
                    assert!(line.starts_with("POST "));
                    write!(
                        s,
                        "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\nConnection: close\r\n\r\n<"
                    )
                    .unwrap();
                    notify.send(()).unwrap();
                } else {
                    assert!(line.starts_with("PUT "));
                    cancel.store(true, Ordering::Release);
                }
                stalled = Some(s);
                continue;
            };
            write!(s,"HTTP/1.1 {status}\r\n{extras}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let _part_deadline = QueryDeadline::after_ms(stall_part.then_some(4000)).enter();
    let id = ShuffleSegmentId {
        job: 1,
        attempt: 2,
        fragment: 0,
    };
    let mut writer = store.segment_writer(id).unwrap();
    let result = (|| {
        for _ in 0..3 {
            writer.append(vec![1; 5 << 20])?;
        }
        let _completion_deadline = QueryDeadline::after_ms((!stall_part).then_some(800)).enter();
        writer.finish()
    })();
    assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
    drop(writer);
    peer.join().unwrap();
}

#[test]
fn cancellation_during_upload_part_retries_abort_after_server_cooldown() {
    interrupt_upload(None);
}

#[test]
fn deadline_during_multipart_completion_body_still_aborts_upload() {
    // finish() can still upload buffered parts. Keep the full query budget
    // available and start the transport timer on the incomplete response.
    let host = GlobalContext::builder_from_host()
        .fixed_time(GlobalContext::current().now_system_time())
        .build();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let io = Arc::new(IoGlobalContext::with_runtime(runtime));
    host.set_extension(io.clone());
    io.runtime().block_on(async {
        let (notify, mut stalled) = mpsc::unbounded();
        let upload = tokio::task::spawn_blocking(move || {
            let _host = host.enter();
            interrupt_upload(Some(notify));
        });
        // Resume even if the peer failed so cleanup can still use timers.
        let ready = stalled.recv().await;
        tokio::time::resume();
        upload.await.unwrap();
        ready.expect("peer exited before stalling multipart completion");
    });
}

fn parse_part_number(request_line: &str) -> Option<usize> {
    let target = request_line.split_whitespace().nth(1)?;
    let query = target.split_once('?')?.1;
    query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == "partNumber").then(|| v.parse::<usize>().ok())?
    })
}

fn content_length(headers: &str) -> u64 {
    headers
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|s| s.trim().parse::<u64>().ok())
        })
        .unwrap_or(0)
}

#[test]
fn concurrent_multipart_upload_writes_parts_in_parallel_and_completes() {
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;

    use parking_lot::Condvar;
    use parking_lot::Mutex;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let credentials = super::fixture_s3(format!("http://{}", listener.local_addr().unwrap()))
        .credentials_ref()
        .clone();
    let base_store = OpenDalShuffleStore::open("s3://fixture-bucket/shuffle", credentials).unwrap();
    let observed_put_bytes = Arc::new(AtomicU64::new(0));
    let put_bytes_observer = observed_put_bytes.clone();
    let store = base_store
        .with_request_observer(Arc::new(move |is_get, bytes, _, _| {
            if !is_get {
                put_bytes_observer.fetch_add(bytes, Ordering::Relaxed);
            }
        }))
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let barrier_state = Arc::new((Mutex::new(0usize), Condvar::new()));
    let parts = Arc::new(Mutex::new(BTreeMap::<usize, Vec<u8>>::new()));
    let completed = Arc::new(AtomicBool::new(false));

    listener.set_nonblocking(true).unwrap();
    let server_stop = stop.clone();
    let server_in_flight = in_flight.clone();
    let server_max_in_flight = max_in_flight.clone();
    let server_barrier = barrier_state.clone();
    let server_parts = parts.clone();
    let server_completed = completed.clone();

    let server = std::thread::spawn(move || {
        let mut workers = Vec::new();
        while !server_stop.load(Ordering::Acquire) {
            let (mut s, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(_) => break,
            };
            let in_flight = server_in_flight.clone();
            let max_in_flight = server_max_in_flight.clone();
            let barrier = server_barrier.clone();
            let parts = server_parts.clone();
            let completed = server_completed.clone();
            workers.push(std::thread::spawn(move || {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                let mut r = BufReader::new(&mut s);
                let headers = super::read_headers(&mut r);
                if headers.is_empty() {
                    return;
                }
                let line = headers.lines().next().unwrap().to_owned();
                let len = content_length(&headers) as usize;
                let mut body = vec![0u8; len];
                if len > 0 {
                    r.read_exact(&mut body).unwrap();
                }
                let (status, extras, resp_body) = if line.starts_with("POST ")
                    && line.contains("?uploads")
                {
                    (
                        "200 OK",
                        String::new(),
                        "<InitiateMultipartUploadResult><UploadId>fixture-concurrent</UploadId></InitiateMultipartUploadResult>".to_owned(),
                    )
                } else if line.starts_with("PUT ") && line.contains("uploadId=fixture-concurrent") {
                    let part_num = parse_part_number(&line).expect("partNumber query param");
                    let cur = in_flight.fetch_add(1, Ordering::AcqRel) + 1;
                    max_in_flight.fetch_max(cur, Ordering::AcqRel);
                    {
                        let (lock, cv) = &*barrier;
                        let mut seen = lock.lock();
                        *seen = (*seen).max(cur);
                        if *seen >= 2 {
                            cv.notify_all();
                        } else {
                            let deadline = fastant::Instant::now() + Duration::from_secs(15);
                            while *seen < 2 {
                                let remaining =
                                    deadline.saturating_duration_since(fastant::Instant::now());
                                if remaining.is_zero() {
                                    break;
                                }
                                cv.wait_for(&mut seen, remaining);
                            }
                        }
                    }
                    parts.lock().insert(part_num, body);
                    in_flight.fetch_sub(1, Ordering::AcqRel);
                    (
                        "200 OK",
                        format!("ETag: \"part-{part_num}\"\r\n"),
                        String::new(),
                    )
                } else if line.starts_with("POST ") && line.contains("uploadId=fixture-concurrent") {
                    completed.store(true, Ordering::Release);
                    (
                        "200 OK",
                        String::new(),
                        "<CompleteMultipartUploadResult><ETag>\"final\"</ETag></CompleteMultipartUploadResult>".to_owned(),
                    )
                } else {
                    panic!("unexpected S3 request: {line}");
                };
                write!(
                    s,
                    "HTTP/1.1 {status}\r\n{extras}Content-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                )
                .unwrap();
            }));
        }
        for w in workers {
            w.join().unwrap();
        }
    });

    let id = ShuffleSegmentId {
        job: 9,
        attempt: 1,
        fragment: 0,
    };
    let part_len = store.segment_block_bytes();
    assert_eq!(store.segment_upload_concurrency(), 4);
    let mut writer = store.segment_writer_concurrent(id, 4).unwrap();
    let patterns = [0x11u8, 0x22, 0x33, 0x44];
    for pat in patterns {
        writer.append(vec![pat; part_len]).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);

    stop.store(true, Ordering::Release);
    server.join().unwrap();

    assert!(completed.load(Ordering::Acquire));
    assert!(
        max_in_flight.load(Ordering::Acquire) >= 2,
        "expected >= 2 concurrent multipart part uploads, observed {}",
        max_in_flight.load(Ordering::Acquire)
    );
    let uploaded = parts.lock();
    let reassembled: Vec<u8> = uploaded.values().flat_map(|v| v.iter().copied()).collect();
    assert_eq!(reassembled.len(), patterns.len() * part_len + 1);
    for (idx, &pat) in patterns.iter().enumerate() {
        let start = idx * part_len;
        assert!(
            reassembled[start..start + part_len]
                .iter()
                .all(|&b| b == pat)
        );
    }
    assert_eq!(*reassembled.last().unwrap(), 0);
    assert!(
        observed_put_bytes.load(Ordering::Relaxed) >= (patterns.len() * part_len) as u64,
        "expected observer to track concurrent multipart uploads"
    );
}

#[test]
fn concurrent_multipart_upload_cancellation_aborts_in_flight_parts() {
    use parking_lot::Mutex;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let credentials = super::fixture_s3(format!("http://{}", listener.local_addr().unwrap()))
        .credentials_ref()
        .clone();
    let cancel = Arc::new(AtomicBool::new(false));
    let store = OpenDalShuffleStore::open("s3://fixture-bucket/shuffle", credentials)
        .unwrap()
        .with_cancellation(Some(cancel.clone()));

    let stop = Arc::new(AtomicBool::new(false));
    let aborted = Arc::new(AtomicBool::new(false));
    let stalled_sockets = Arc::new(Mutex::new(Vec::new()));

    listener.set_nonblocking(true).unwrap();
    let server_stop = stop.clone();
    let server_aborted = aborted.clone();
    let server_stalled = stalled_sockets.clone();
    let server_cancel = cancel.clone();

    let server = std::thread::spawn(move || {
        let mut workers = Vec::new();
        while !server_stop.load(Ordering::Acquire) {
            let (mut s, _) = match listener.accept() {
                Ok(pair) => pair,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                }
                Err(_) => break,
            };
            let aborted = server_aborted.clone();
            let stalled = server_stalled.clone();
            let cancel = server_cancel.clone();
            workers.push(std::thread::spawn(move || {
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut r = BufReader::new(&mut s);
                let headers = super::read_headers(&mut r);
                if headers.is_empty() {
                    return;
                }
                let line = headers.lines().next().unwrap().to_owned();
                let len = content_length(&headers);
                let _ = std::io::copy(&mut r.take(len), &mut std::io::sink());
                if line.starts_with("POST ") && line.contains("?uploads") {
                    let body = "<InitiateMultipartUploadResult><UploadId>fixture-cancel</UploadId></InitiateMultipartUploadResult>";
                    let _ = write!(
                        s,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                } else if line.starts_with("PUT ") && line.contains("uploadId=fixture-cancel") {
                    let mut guard = stalled.lock();
                    guard.push(s);
                    if guard.len() >= 2 {
                        cancel.store(true, Ordering::Release);
                    }
                } else if line.starts_with("DELETE ") && line.contains("uploadId=fixture-cancel") {
                    aborted.store(true, Ordering::Release);
                    let _ = write!(
                        s,
                        "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                }
            }));
        }
        for w in workers {
            w.join().unwrap();
        }
    });

    let _deadline = QueryDeadline::after_ms(Some(8_000)).enter();
    let id = ShuffleSegmentId {
        job: 10,
        attempt: 1,
        fragment: 0,
    };
    let part_len = store.segment_block_bytes();
    let mut writer = store.segment_writer_concurrent(id, 4).unwrap();
    let result = (|| {
        for _ in 0..4 {
            writer.append(vec![0x5a; part_len])?;
        }
        writer.finish()
    })();
    assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
    drop(writer);

    stop.store(true, Ordering::Release);
    stalled_sockets.lock().clear();
    server.join().unwrap();
    assert!(
        aborted.load(Ordering::Acquire),
        "expected DELETE abort for cancelled concurrent multipart upload"
    );
}
