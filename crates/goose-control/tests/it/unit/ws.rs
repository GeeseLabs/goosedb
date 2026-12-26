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

use std::time::Duration;

use goose_control::worker_channel::ws::*;
use goose_ir::ErrorCode;
use tokio::io::AsyncWriteExt;

#[test]
fn rfc6455_accept_key_matches_spec_vector() {
    assert_eq!(
        websocket_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
}

#[tokio::test]
async fn client_and_server_round_trip_small_medium_large_and_control_frames() {
    let (a, b) = tokio::io::duplex(256 * 1024);
    let mut client = WsStream::new(a, WsRole::Client, Vec::new());
    let mut server = WsStream::new(b, WsRole::Server, Vec::new());

    let cases = vec![
        vec![],
        b"hello world".to_vec(),
        vec![0xab; 1024],
        vec![0xcd; 70_000],
    ];
    for payload in &cases {
        client.write_binary(payload).await.unwrap();
        assert_eq!(
            server.read_message(1024 * 1024).await.unwrap(),
            WsMessage::Binary(payload.clone())
        );
        server.write_binary(payload).await.unwrap();
        assert_eq!(
            client.read_message(1024 * 1024).await.unwrap(),
            WsMessage::Binary(payload.clone())
        );
    }

    client.write_ping(b"hb").await.unwrap();
    assert_eq!(
        server.read_message(1024).await.unwrap(),
        WsMessage::Ping(b"hb".to_vec())
    );
    server.write_pong(b"hb").await.unwrap();
    assert_eq!(
        client.read_message(1024).await.unwrap(),
        WsMessage::Pong(b"hb".to_vec())
    );
    client.write_close().await.unwrap();
    assert_eq!(server.read_message(1024).await.unwrap(), WsMessage::Close);
}

#[tokio::test]
async fn enforces_max_bytes_and_masking_rules() {
    let (mut raw, server_end) = tokio::io::duplex(4096);
    let mut server = WsStream::new(server_end, WsRole::Server, Vec::new());
    // Unmasked client binary frame must be rejected by server.
    raw.write_all(&[0x82, 0x02, b'o', b'k']).await.unwrap();
    assert!(server.read_message(1024).await.is_err());

    // Oversized payload is rejected before reading.
    let (a, b) = tokio::io::duplex(4096);
    let mut client = WsStream::new(a, WsRole::Client, Vec::new());
    let mut server = WsStream::new(b, WsRole::Server, Vec::new());
    client.write_binary(&[1u8; 200]).await.unwrap();
    assert!(server.read_message(64).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn ws_read_message_timeout_detects_silent_half_open_peer() {
    let (_peer, local) = tokio::io::duplex(1024);
    let mut ws = WsStream::new(local, WsRole::Client, Vec::new());
    let err = ws
        .read_message_timeout(64 * 1024, Duration::from_secs(30))
        .await
        .expect_err("silent peer must trigger WebSocket read timeout");
    assert_eq!(err.code, ErrorCode::Timeout);
}
