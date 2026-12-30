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
use std::io::Write;

use goose_control::ControlPlane;
use goose_control::http_protocol::HttpOut;
use goose_control::http_protocol::ParsedHttpRequest;
use goose_control::http_server::jobs::*;
use goose_control::http_server::route_request_for_test;
use tokio::io::AsyncReadExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_result_encoder_never_terminates_the_body() {
    for (chunked, panics) in [(true, true), (true, false), (false, true), (false, false)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = tokio::net::TcpStream::connect(listener.local_addr().unwrap());
        let (client, server) = tokio::join!(client, listener.accept());
        let mut client = client.unwrap();
        let (mut server, _) = server.unwrap();
        let mut out = HttpOut::empty(200);
        out.stream = Some(spawn_chunk_producer(
            goose_ir::GlobalContext::global(),
            move |mut writer| {
                writer.write_all(b"partial,")?;
                if panics {
                    panic!("encoder failure");
                }
                writer.write_all(b"rest")
            },
        ));
        let written =
            goose_control::http_protocol::write_http_response(&mut server, out, false, chunked)
                .await;
        assert_eq!(written.is_ok(), !chunked || !panics);
        drop(server);
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        let text = String::from_utf8_lossy(&bytes);
        if !chunked {
            if panics {
                assert!(text.starts_with("HTTP/1.1 500 "), "{text}");
                assert!(!text.contains("partial,"));
            } else {
                assert!(text.contains("Content-Length: 12\r\n"));
                assert!(text.ends_with("partial,rest"));
            }
            continue;
        }
        assert!(text.contains("partial,"), "{text}");
        assert_eq!(text.ends_with("0\r\n\r\n"), !panics, "{text}");
    }
}

#[tokio::test]
async fn jobs_list_emits_listing_scope_directly_in_json_payload() {
    let control = ControlPlane::new(Default::default());
    let req = ParsedHttpRequest {
        method: "GET".into(),
        path: "/api/v1/jobs".into(),
        query: HashMap::new(),
        headers: HashMap::from([("host".into(), "127.0.0.1:8080".into())]),
        body: Vec::new(),
        keep_alive: false,
        http_11: true,
    };
    let resp = route_request_for_test(req, ([127, 0, 0, 1], 8080).into(), &control).await;
    assert_eq!(resp.status, 200);
    let payload: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(payload["listing_scope"], "memory");
    assert_eq!(payload["total_count"], 0);
    assert_eq!(payload["returned_count"], 0);
    assert_eq!(payload["truncated"], false);
    assert_eq!(payload["jobs"].as_array().unwrap().len(), 0);
}
