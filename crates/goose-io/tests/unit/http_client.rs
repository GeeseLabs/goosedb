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

use goose_io::http_client::*;
#[tokio::test]
async fn http_client_supports_https_urls_and_requires_complete_bodies() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    assert!(validate_http_url("https://catalog.example.com/v1").is_ok());
    assert!(validate_http_url("ftp://catalog.example.com/v1").is_err());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for response in [
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\n{}\r\n0\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{"[..],
        ] {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req_buf = [0u8; 512];
            let _ = sock.read(&mut req_buf).await;
            sock.write_all(response).await.unwrap();
            sock.shutdown().await.unwrap();
        }
    });
    let url = format!("http://{addr}/test");
    let ok = http_request("GET", &url, None, &[]).await.unwrap();
    assert_eq!(ok.status, 200);
    assert_eq!(ok.body, b"{}");
    assert!(http_request("GET", &url, None, &[]).await.is_err());
    server.await.unwrap();
}
