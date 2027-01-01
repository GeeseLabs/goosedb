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
use std::time::Duration;

use goose_control::http_protocol::*;
use goose_control::jobs::format::Format;
use goose_control::jobs::live::Attachment;
use goose_control::jobs::live::LiveArrow;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[tokio::test]
async fn declared_body_length_is_not_reserved_before_bytes_arrive() {
    assert_eq!(
        body_buffer(MAX_HTTP_BODY_BYTES, b"abc").capacity(),
        INITIAL_HTTP_BODY_CAPACITY
    );
    assert_eq!(body_buffer(3, b"abc").capacity(), 3);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let head = format!(
        "POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: {MAX_HTTP_BODY_BYTES}\r\n"
    );
    for (credential, requires_bearer, status) in [
        ("", true, 401),
        ("Authorization: Bearer \r\n", true, 401),
        ("Authorization: Bearer fixture\r\n", true, 400),
        ("", false, 400),
    ] {
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut server, _) = listener.accept().await.unwrap();
        client
            .write_all(format!("{head}{credential}\r\npartial").as_bytes())
            .await
            .unwrap();
        if status == 400 {
            // A credentialed or public request waits for the body; the peer then closes.
            client.shutdown().await.unwrap();
        }
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            read_http_request(&mut server, &mut Vec::new(), |path, authorization| {
                assert_eq!(path, "/api/v1/jobs");
                requires_bearer && !authorization.is_some_and(|v| v.ends_with("fixture"))
            }),
        )
        .await
        .expect("an unauthenticated body is refused without waiting for it")
        .err()
        .unwrap();
        assert_eq!(error.http_status(), status);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn arrow_and_http_terminators_require_successful_publication() {
    let mut responses = Vec::new();
    for (chunked, committed) in [(false, false), (true, false), (true, true)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap());
        let (client, server) = tokio::join!(client, listener.accept());
        let mut client = client.unwrap();
        let (mut server, _) = server.unwrap();
        let stream = Arc::new(LiveArrow::new(
            goose_ir::GlobalContext::builder_from_host().build(),
            Arc::default(),
        ));
        let producer = stream.clone();
        let worker = std::thread::spawn(move || {
            let started = producer.start_empty(&goose_ir::Schema::new(vec![]));
            if chunked {
                started.unwrap();
                producer.finish_encoder().unwrap();
            }
            producer.publish(committed);
        });
        stream.wait(Duration::from_secs(5)).await;
        let Attachment::Attached(body, guard) = stream.attach(Format::Arrow) else {
            panic!("expected schema")
        };
        let mut out = HttpOut::empty(200);
        out.stream = Some(body);
        out.live = Some(guard);
        assert_eq!(
            write_http_response(&mut server, out, false, chunked)
                .await
                .is_ok(),
            !chunked || committed
        );
        drop(server);
        worker.join().unwrap();
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        if !chunked {
            assert!(bytes.starts_with(b"HTTP/1.1 400 "));
            assert!(String::from_utf8_lossy(&bytes).contains("stream_unsupported"));
            continue;
        }
        assert!(bytes.starts_with(b"HTTP/1.1 200 OK"));
        responses.push(bytes);
    }
    // The schema is identical. Only a committed result adds the complete
    // eight-byte Arrow EOS chunk and the zero-length HTTP terminator.
    assert_eq!(
        responses[1].strip_prefix(responses[0].as_slice()),
        Some(b"8\r\n\xff\xff\xff\xff\0\0\0\0\r\n0\r\n\r\n".as_slice())
    );
}

#[test]
fn socket_authority_validates_literals_and_port() {
    for (host, socket, matches) in [
        ("127.0.0.2:8080", "127.0.0.2:8080", true),
        ("[0:0:0:0:0:0:0:1]:8080", "[::1]:8080", true),
        ("[::ffff:127.0.0.1]", "127.0.0.1:80", true),
        ("127.0.0.1", "[::ffff:127.0.0.1]:80", true),
        ("192.0.2.3:8080", "192.0.2.3:8080", true),
        ("192.0.2.4:8080", "192.0.2.3:8080", false),
        ("127.0.0.2:8081", "127.0.0.2:8080", false),
    ] {
        assert_eq!(
            Authority::parse(host)
                .unwrap()
                .matches_socket(socket.parse().unwrap()),
            matches,
            "{host}"
        );
    }
    for invalid in ["", "localhost:", "[::1", "a..b", "localhost:65536"] {
        assert!(Authority::parse(invalid).is_none(), "{invalid}");
    }
}

#[test]
fn origins_normalize_default_ports() {
    let host = Authority::parse("service.example").unwrap();
    assert!(host.matches_origin("http://SERVICE.example:80"));
    assert!(host.matches_origin("https://service.example:443"));
    assert!(!host.matches_origin("https://service.example:80"));
    let host = Authority::parse("service.example:443").unwrap();
    assert!(host.matches_origin("https://service.example"));
    assert!(!host.matches_origin("http://service.example"));
}
