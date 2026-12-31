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
use std::sync::mpsc;
use std::time::Duration;

use goose_io::IoGlobalContext;
use goose_io::ObjectStore;
use goose_io::OpenDalObjectStore;
use goose_io::run_io;
use goose_io::test_utils::http_client::catalog_request;
use goose_io::test_utils::opendal_store::OpenDalObjectStoreTestExt;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use tokio::time::Instant;

#[derive(Clone, Copy, PartialEq)]
enum Path {
    Signed,
    Catalog,
    S3,
    ConditionalPut,
}

fn serve(
    listener: TcpListener,
    notified: mpsc::Sender<()>,
    path: Path,
    cancel: bool,
) -> Vec<(bool, Duration)> {
    let mut events = Vec::new();
    let start = Instant::now();
    while events.len() < if cancel { 2 } else { 3 } {
        let (mut socket, _) = match listener.accept() {
            Ok(s) => s,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    start.elapsed() < Duration::from_secs(8),
                    "missing requests: {events:?}"
                );
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            Err(e) => panic!("{e}"),
        };
        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(4)))
            .unwrap();
        let mut reader = BufReader::new(&mut socket);
        let headers = super::read_headers(&mut reader);
        let request = headers.lines().next().unwrap();
        let key = request
            .split_whitespace()
            .nth(1)
            .unwrap()
            .split('?')
            .next()
            .unwrap();
        let is_a = key.ends_with("/a");
        if is_a && path == Path::ConditionalPut {
            assert!(request.starts_with("PUT "));
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("if-match: \"version-a\"")
            );
            let mut body = [0; 2];
            reader.read_exact(&mut body).unwrap();
            assert_eq!(&body, b"xy");
        } else {
            assert!(request.starts_with("GET "));
        }
        let first_event = events.is_empty();
        events.push((is_a, start.elapsed()));
        let (status, extra, body) = if first_event {
            assert!(is_a);
            if path == Path::Signed {
                ("429 Too Many Requests", "Retry-After: 1\r\n", "")
            } else {
                (
                    "503 Service Unavailable",
                    "Retry-After: 1\r\n",
                    "<Error><Code>SlowDown</Code></Error>",
                )
            }
        } else if is_a && path == Path::ConditionalPut {
            (
                "412 Precondition Failed",
                "",
                "<Error><Code>PreconditionFailed</Code></Error>",
            )
        } else if path == Path::Catalog {
            ("200 OK", "", "x")
        } else {
            ("206 Partial Content", "Content-Range: bytes 0-0/1\r\n", "x")
        };
        write!(
            socket,
            "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        if first_event {
            notified.send(()).unwrap();
        }
    }
    events
}

fn check(path: Path, cancel: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    host.set_extension(Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(
        1, 1, 1,
    )));
    let _host = host.enter();
    let (store, a, b) = if matches!(path, Path::Signed | Path::Catalog) {
        (
            OpenDalObjectStore::new(),
            format!("{endpoint}/a?view=fixture"),
            format!("{endpoint}/b?view=fixture"),
        )
    } else {
        (
            super::fixture_s3(endpoint),
            "s3://fixture-bucket/a".into(),
            "s3://fixture-bucket/b".into(),
        )
    };
    let (notified, first) = mpsc::channel();
    std::thread::scope(|threads| {
        let peer = threads.spawn(move || serve(listener, notified, path, cancel));
        let req = threads.spawn(|| {
            let _host = host.enter();
            let _deadline = QueryDeadline::after_ms(Some(if cancel { 350 } else { 4000 })).enter();
            if path == Path::Catalog {
                catalog_get(&a).map(|_| ())
            } else if path == Path::ConditionalPut {
                let st = store.clone();
                let a = a.clone();
                run_io(async move { st.write_if_match(&a, "\"version-a\"", b"xy".to_vec()).await })
            } else {
                let st = store.clone();
                let a = a.clone();
                run_io(async move { st.get_range(&a, 0, 1).await }).map(|_| ())
            }
        });
        first.recv_timeout(Duration::from_secs(4)).unwrap();
        let _deadline = QueryDeadline::after_ms(Some(4000)).enter();
        if path == Path::Catalog {
            assert_eq!(catalog_get(&b).unwrap().body, b"x");
        } else {
            let st = store.clone();
            let b = b.clone();
            assert_eq!(
                run_io(async move { st.get_range(&b, 0, 1).await })
                    .unwrap()
                    .as_ref(),
                b"x"
            );
        }
        let result = req.join().unwrap();
        if cancel {
            assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
        } else if path == Path::ConditionalPut {
            assert_eq!(result.unwrap_err().code, ErrorCode::CasConflict);
        } else {
            result.unwrap();
        }
        let events = peer.join().unwrap();
        assert!(
            !events[1].0,
            "independent B must pass before the retry: {events:?}"
        );
        if !cancel {
            assert!(events[2].0);
            assert!(
                events[2].1 - events[0].1 >= Duration::from_secs(1),
                "retried too early: {events:?}"
            );
        }
        assert_eq!(io.weighted_io.available(), 1);
        if path != Path::Catalog {
            assert_eq!(store.metrics().unwrap().snapshot().max_inflight, 1);
        }
    });
}

fn catalog_get(url: &str) -> exn::Result<goose_io::http_client::HttpResponse, goose_io::IoError> {
    let url = url.to_owned();
    run_io(
        async move { catalog_request("GET", &url, None, &[], None, Default::default(), true).await },
    )
}

#[test]
fn catalog_backoff_yields_and_obeys_cancellation() {
    check(Path::Catalog, false);
    check(Path::Catalog, true);
}

#[test]
fn signed_backoff_yields_and_obeys_retry_after() {
    check(Path::Signed, false);
}
#[test]
fn s3_backoff_yields_and_obeys_retry_after() {
    check(Path::S3, false);
}
#[test]
fn s3_conditional_retry_preserves_the_precondition() {
    check(Path::ConditionalPut, false);
}
#[test]
fn deadline_during_backoff_releases_the_slot() {
    check(Path::Signed, true);
    check(Path::S3, true);
}

#[test]
fn retry_after_accepts_http_date_and_delta_seconds() {
    let mut headers = http::HeaderMap::new();
    for (value, expected) in [
        ("12", Some(Duration::from_secs(12))),
        ("Sun, 06 Nov 1994 08:49:37 GMT", Some(Duration::ZERO)),
        ("invalid", None),
        (
            "999999999999999999999999",
            Some(Duration::from_secs(u64::MAX)),
        ),
    ] {
        headers.insert(http::header::RETRY_AFTER, value.parse().unwrap());
        assert_eq!(
            goose_io::test_utils::opendal_store::transport::retry_after(&headers),
            expected
        );
    }
}

#[test]
fn conditional_write_with_a_lost_ack_is_sent_once() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|threads| {
        let peer = threads.spawn(|| {
            let mut calls = 0;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                let (mut sock, _) = match listener.accept() {
                    Ok(s) => s,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(e) => panic!("{e}"),
                };
                sock.set_nonblocking(false).unwrap();
                let mut buf = BufReader::new(&mut sock);
                let headers = super::read_headers(&mut buf);
                assert!(headers.starts_with("PUT "));
                let mut bytes = [0; 2];
                buf.read_exact(&mut bytes).unwrap();
                assert_eq!(&bytes, b"xy");
                calls += 1;
                // The write reached storage but its response was lost.
            }
            calls
        });
        let store = super::fixture_s3(endpoint);
        let result = run_io(async move {
            store
                .write_if_match("s3://fixture-bucket/a", "\"v1\"", b"xy".to_vec())
                .await
        });
        done.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(peer.join().unwrap(), 1);
        assert!(result.is_err());
    });
}
