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

//! In-memory entry point for fuzzing the HTTP request parser. Not a stable API.
//!
//! [`fuzz_once`] feeds bytes to the same `read_http_request` the server runs on each connection,
//! through an in-memory stream instead of a socket, so a run is deterministic and needs neither a
//! runtime nor a control plane.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;

use crate::http_protocol::Authority;
use crate::http_protocol::is_header_name_byte;
use crate::http_protocol::read_http_request;

/// Requests parsed from one input; later requests use bytes pipelined after earlier ones.
const MAX_PIPELINED_REQUESTS: usize = 4;

/// Parses `data` as a connection's bytes followed by end of stream, then checks every request it
/// accepts. Panics only when the parser breaks one of its framing invariants.
pub fn fuzz_once(data: &[u8]) {
    let mut stream = SliceStream { input: data };
    let mut leftover = Vec::new();
    for index in 0..MAX_PIPELINED_REQUESTS {
        // API routes refuse any credential other than the fixture bearer token.
        let refuses_credential = |path: &str, authorization: Option<&str>| {
            path.starts_with("/api/") && authorization != Some("Bearer fixture")
        };
        let parsed = ready(read_http_request(
            &mut stream,
            &mut leftover,
            refuses_credential,
        ));
        match parsed {
            Ok(Some(request)) => {
                assert!(
                    !request.method.is_empty() && request.method.bytes().all(is_header_name_byte),
                    "accepted method {:?}",
                    request.method
                );
                assert!(
                    request.path.starts_with('/'),
                    "accepted path {:?}",
                    request.path
                );
                assert!(
                    request
                        .headers
                        .keys()
                        .all(|key| !key.is_empty() && key.bytes().all(is_header_name_byte))
                );
                if let Some(host) = request.headers.get("host") {
                    let authority = Authority::parse(host).expect("validated Host header");
                    let _ = authority.matches_socket(([127, 0, 0, 1], 8080).into());
                    let _ = authority.matches_origin(&format!("http://{host}"));
                }
                if request.method == "POST" && request.path == "/api/v1/uploads" {
                    if let Some(encoding) = request.headers.get("transfer-encoding") {
                        assert!(request.http_11 && encoding.eq_ignore_ascii_case("chunked"));
                        assert!(!request.headers.contains_key("content-length"));
                    }
                    assert!(request.body.is_empty() && !request.keep_alive);
                    // The stream and leftover buffer still contain the deferred body.
                    return;
                }
                assert!(!request.headers.contains_key("transfer-encoding"));
                let declared = request
                    .headers
                    .get("content-length")
                    .map_or(0, |len| len.parse::<usize>().expect("validated length"));
                assert_eq!(request.body.len(), declared);
            }
            Ok(None) => {
                assert!(
                    index > 0 || data.is_empty(),
                    "no request in non-empty input"
                );
                return;
            }
            Err(error) => {
                assert!(
                    matches!(error.http_status(), 400 | 401 | 413 | 431),
                    "unexpected status for {error}"
                );
                return;
            }
        }
    }
}

/// Polls a future whose I/O is all in memory, so it completes on its first poll.
fn ready<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => unreachable!("in-memory reads and writes never wait"),
    }
}

/// Reads return the input and then end of stream; writes, such as `100 Continue`, are discarded.
struct SliceStream<'a> {
    input: &'a [u8],
}

impl AsyncRead for SliceStream<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let (head, tail) = self.input.split_at(self.input.len().min(buf.remaining()));
        buf.put_slice(head);
        self.input = tail;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for SliceStream<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Well-formed requests covering query strings, bodies, IPv6 hosts, HTTP/1.0 and `Expect`.
pub fn corpus() -> Vec<Vec<u8>> {
    [
        "GET /api/v1/jobs?limit=5&q=%41+b&flag HTTP/1.1\r\nHost: localhost:8080\r\nConnection: close\r\n\r\n",
        "POST /api/v1/jobs HTTP/1.1\r\nHost: [::1]:9000\r\nAuthorization: Bearer t\r\nContent-Length: 11\r\n\r\n{\"sql\":\"1\"}",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
        "PUT /a%2Fb%zz HTTP/1.0\r\nOrigin: http://example.com\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
        "DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nX-Goose-Tenant: t\r\nContent-Length: 2\r\n\r\nok",
        "GET / HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: b\r\nContent-Length: 1\r\n\r\nx",
    ]
    .iter()
    .map(|request| request.as_bytes().to_vec())
    .collect()
}
