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

use goose_io::LocationPolicy;
use goose_io::iceberg::rest_client::IcebergRestClient;
use goose_io::iceberg::rest_client::RestCatalogAuth;
use goose_io::mounts::MountSpec;
use goose_io::secrets::SecretRegistry;
use goose_ir::ErrorCode;

use super::common::TestDir;

async fn read_headers(sock: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    while !request.ends_with(b"\r\n\r\n") {
        let count = sock.read(&mut chunk).await.unwrap();
        assert!(count > 0 && request.len() + count <= 16384);
        request.extend_from_slice(&chunk[..count]);
    }
    String::from_utf8(request).unwrap()
}

async fn send_json(sock: &mut tokio::net::TcpStream, body: &str) {
    use tokio::io::AsyncWriteExt;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    sock.write_all(response.as_bytes()).await.unwrap();
    sock.shutdown().await.unwrap();
}

async fn listing_server(
    path: &'static str,
    pages: &'static [(&'static str, &'static str)],
) -> (IcebergRestClient, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog");
    let server = tokio::spawn(async move {
        for (suffix, body) in pages {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut socket).await;
            assert_eq!(
                request.lines().next().unwrap(),
                format!("GET /v1/catalog/namespaces{path}{suffix} HTTP/1.1")
            );
            send_json(&mut socket, body).await;
        }
    });
    (client, server)
}

#[tokio::test]
async fn list_tables_visits_both_pages() {
    let (client, server) = listing_server("/sales/tables", &[
        ("", r#"{"identifiers":[{"namespace":["sales"],"name":"a"}],"next-page-token":"b +/%&?"}"#),
        ("?pageToken=b%20%2B%2F%25%26%3F", r#"{"identifiers":[{"namespace":["sales"],"name":"b"}]}"#),
    ]).await;
    let tables = client.list_tables("sales").await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
    server.await.unwrap();
}

#[tokio::test]
async fn list_namespaces_continues_after_an_empty_page() {
    let (client, server) = listing_server(
        "",
        &[
            ("", r#"{"namespaces":[],"next-page-token":"first"}"#),
            (
                "?pageToken=first",
                r#"{"namespaces":[["db"]],"next-page-token":null}"#,
            ),
        ],
    )
    .await;
    assert_eq!(client.list_namespaces().await.unwrap(), [["db"]]);
    server.await.unwrap();
}

#[tokio::test]
async fn list_namespaces_rejects_token_cycles() {
    let (client, server) = listing_server(
        "",
        &[
            ("", r#"{"namespaces":[],"next-page-token":"a"}"#),
            ("?pageToken=a", r#"{"namespaces":[],"next-page-token":"b"}"#),
            ("?pageToken=b", r#"{"namespaces":[],"next-page-token":"a"}"#),
        ],
    )
    .await;
    assert_eq!(
        client.list_namespaces().await.unwrap_err().code,
        ErrorCode::DataCorruption
    );
    server.await.unwrap();
}

#[tokio::test]
async fn catalog_request_reads_current_token_file() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = TestDir::new("catalog_token");
    let path = dir.path().join("token");
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog")
        .with_auth(RestCatalogAuth::BearerFile(path.clone()));
    let server = tokio::spawn(async move {
        for token in ["first-test-token", "second-test-token"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut socket).await;
            assert!(request.starts_with("GET /v1/catalog/namespaces "));
            assert!(request.lines().any(|line| {
                line.eq_ignore_ascii_case(&format!("Authorization: Bearer {token}"))
            }));
            send_json(&mut socket, r#"{"namespaces":[]}"#).await;
        }
    });
    for token in ["first-test-token", "second-test-token"] {
        std::fs::write(&path, token).unwrap();
        assert!(client.list_namespaces().await.unwrap().is_empty());
    }
    server.await.unwrap();
}

#[tokio::test]
async fn lazily_discovers_and_reuses_catalog_prefix_override() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mount = MountSpec::new(
        format!("http://{}", listener.local_addr().unwrap()),
        Some("lake".into()),
        [("warehouse".into(), "warehouse / archived".into())],
        &LocationPolicy::default(),
    )
    .unwrap();
    let client = mount.rest_client(&SecretRegistry::default()).unwrap();
    let server = tokio::spawn(async move {
        for (path, body) in [
            (
                "/v1/config?warehouse=warehouse%20%2F%20archived",
                r#"{"overrides":{"prefix":"archive/v1"}}"#,
            ),
            (
                "/v1/archive%2Fv1/namespaces",
                r#"{"namespaces":[["events"]]}"#,
            ),
            (
                "/v1/archive%2Fv1/namespaces/events/tables",
                r#"{"identifiers":[]}"#,
            ),
        ] {
            let (mut sock, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut sock).await;
            assert_eq!(
                request.lines().next().unwrap(),
                format!("GET {path} HTTP/1.1")
            );
            send_json(&mut sock, body).await;
        }
    });
    assert_eq!(
        client.list_namespaces().await.unwrap(),
        vec![vec!["events"]]
    );
    assert!(client.list_tables("events").await.unwrap().is_empty());
    server.await.unwrap();
}

const VIEWS: &str = "/v1/catalog/namespaces/sales/views";
const VIEW_V1: &str = "s3://lake/sales/recent/metadata/v1.metadata.json";
const VIEW_V2: &str = "s3://lake/sales/recent/metadata/v2.metadata.json";

/// Reads one request and returns its head and body.
async fn read_request(sock: &mut tokio::net::TcpStream) -> (String, String) {
    use tokio::io::AsyncReadExt;
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_len = loop {
        if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
        let count = sock.read(&mut chunk).await.unwrap();
        assert!(count > 0 && request.len() + count <= 65536);
        request.extend_from_slice(&chunk[..count]);
    };
    let head = String::from_utf8(request[..head_len].to_vec()).unwrap();
    let body_len = head
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().unwrap())
        })
        .unwrap_or(0);
    while request.len() < head_len + body_len {
        let count = sock.read(&mut chunk).await.unwrap();
        assert!(count > 0);
        request.extend_from_slice(&chunk[..count]);
    }
    let body = String::from_utf8(request[head_len..head_len + body_len].to_vec()).unwrap();
    (head, body)
}

async fn respond(sock: &mut tokio::net::TcpStream, status: u16, body: &str) {
    use tokio::io::AsyncWriteExt;
    let response = format!(
        "HTTP/1.1 {status} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    sock.write_all(response.as_bytes()).await.unwrap();
    sock.shutdown().await.unwrap();
}

/// Serves `exchanges` of `(request line, status, response body)` in order and returns the
/// request bodies.
async fn view_server(
    exchanges: Vec<(String, u16, String)>,
) -> (IcebergRestClient, tokio::task::JoinHandle<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog");
    let server = tokio::spawn(async move {
        let mut bodies = Vec::new();
        for (request_line, status, body) in exchanges {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, payload) = read_request(&mut socket).await;
            assert_eq!(
                head.lines().next().unwrap(),
                format!("{request_line} HTTP/1.1")
            );
            respond(&mut socket, status, &body).await;
            bodies.push(payload);
        }
        bodies
    });
    (client, server)
}

fn view_schema() -> goose_iceberg_spec::Schema {
    goose_iceberg_spec::Schema::new(
        0,
        vec![goose_iceberg_spec::Field::new(1, "id", "long", true)],
    )
}

fn view_metadata(definitions: &[&str]) -> goose_iceberg_spec::ViewMetadata {
    let sql = |text: &str| goose_iceberg_spec::ViewRepresentation::goose_sql(text);
    let mut metadata = goose_iceberg_spec::ViewMetadata::create(
        "a865af03-c178-4d48-87b3-97a230841462",
        "s3://lake/sales/recent",
        view_schema(),
        vec![sql(definitions[0])],
        None,
        vec!["sales".into()],
        std::collections::BTreeMap::new(),
        1_700_000_000_000,
    )
    .unwrap();
    for (offset, definition) in definitions[1..].iter().enumerate() {
        metadata = metadata
            .replace(
                view_schema(),
                vec![sql(definition)],
                None,
                vec!["sales".into()],
                None,
                1_700_000_000_001 + offset as i64,
            )
            .unwrap();
    }
    metadata
}

fn load_view_result(location: &str, metadata: &goose_iceberg_spec::ViewMetadata) -> String {
    serde_json::json!({"metadata-location": location, "metadata": metadata}).to_string()
}

fn create_view_request(sql: &str) -> goose_iceberg_catalog::CreateViewRequest {
    goose_iceberg_catalog::CreateViewRequest::new(
        view_schema(),
        vec![goose_iceberg_spec::ViewRepresentation::goose_sql(sql)],
        vec!["sales".into()],
        1_700_000_000_000,
    )
}

fn replace_view_request(sql: &str, expected: &str) -> goose_iceberg_catalog::ReplaceViewRequest {
    goose_iceberg_catalog::ReplaceViewRequest::new(
        view_schema(),
        vec![goose_iceberg_spec::ViewRepresentation::goose_sql(sql)],
        vec!["sales".into()],
        1_700_000_000_001,
    )
    .with_expected_etag(expected)
}

#[tokio::test]
async fn view_endpoints_list_create_replace_and_drop() {
    let v1 = view_metadata(&["SELECT 1 AS id"]);
    let v2 = view_metadata(&["SELECT 1 AS id", "SELECT 2 AS id"]);
    let (client, server) = view_server(vec![
        (
            format!("GET {VIEWS}"),
            200,
            r#"{"identifiers":[{"namespace":["sales"],"name":"recent"}]}"#.into(),
        ),
        (format!("POST {VIEWS}"), 200, load_view_result(VIEW_V1, &v1)),
        (
            format!("GET {VIEWS}/recent"),
            200,
            load_view_result(VIEW_V1, &v1),
        ),
        (
            format!("POST {VIEWS}/recent"),
            200,
            load_view_result(VIEW_V2, &v2),
        ),
        (format!("DELETE {VIEWS}/recent"), 204, String::new()),
    ])
    .await;

    let listed = client.list_views("sales").await.unwrap();
    assert_eq!(
        listed.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
        ["recent"]
    );
    let created = client
        .create_view("sales", "recent", create_view_request("SELECT 1 AS id"))
        .await
        .unwrap();
    assert_eq!(created.metadata_location, VIEW_V1);
    assert_eq!(created.metadata, v1);
    let replaced = client
        .replace_view(
            "sales",
            "recent",
            replace_view_request("SELECT 2 AS id", VIEW_V1),
        )
        .await
        .unwrap();
    assert_eq!(replaced.metadata_location, VIEW_V2);
    assert_eq!(
        replaced.metadata.sql_for_dialect("goose"),
        Some("SELECT 2 AS id")
    );
    client.drop_view("sales", "recent").await.unwrap();

    let bodies = server.await.unwrap();
    let create: serde_json::Value = serde_json::from_str(&bodies[1]).unwrap();
    assert_eq!(create["name"], "recent");
    assert_eq!(create["schema"]["fields"][0]["name"], "id");
    let version = &create["view-version"];
    assert_eq!(version["version-id"], 1);
    assert_eq!(version["representations"][0]["type"], "sql");
    assert_eq!(version["representations"][0]["sql"], "SELECT 1 AS id");
    assert_eq!(version["representations"][0]["dialect"], "goose");

    let commit: serde_json::Value = serde_json::from_str(&bodies[3]).unwrap();
    assert_eq!(
        commit["identifier"],
        serde_json::json!({"namespace": ["sales"], "name": "recent"})
    );
    assert_eq!(
        commit["requirements"],
        serde_json::json!([{"type": "assert-view-uuid", "uuid": v1.view_uuid}])
    );
    let actions: Vec<_> = commit["updates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|update| update["action"].as_str().unwrap())
        .collect();
    assert_eq!(actions, ["add-view-version", "set-current-view-version"]);
    assert_eq!(commit["updates"][0]["view-version"]["version-id"], 2);
    assert_eq!(commit["updates"][1]["view-version-id"], -1);
}

#[tokio::test]
async fn view_endpoint_failures_map_to_error_codes() {
    let error = r#"{"error":{"message":"rejected","type":"Exception","code":400}}"#;
    let v2 = view_metadata(&["SELECT 1 AS id", "SELECT 2 AS id"]);
    let (client, server) = view_server(vec![
        (format!("GET {VIEWS}/missing"), 404, error.into()),
        (format!("POST {VIEWS}"), 409, error.into()),
        (format!("DELETE {VIEWS}/recent"), 403, error.into()),
        (
            format!("GET {VIEWS}/recent"),
            200,
            load_view_result(VIEW_V2, &v2),
        ),
    ])
    .await;

    assert_eq!(
        client.load_view("sales", "missing").await.unwrap_err().code,
        ErrorCode::TableNotFound
    );
    assert_eq!(
        client
            .create_view("sales", "recent", create_view_request("SELECT 1 AS id"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        client.drop_view("sales", "recent").await.unwrap_err().code,
        ErrorCode::AccessDenied
    );
    // A stale base fails before any commit is sent.
    assert_eq!(
        client
            .replace_view(
                "sales",
                "recent",
                replace_view_request("SELECT 3 AS id", VIEW_V1),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    assert_eq!(server.await.unwrap().len(), 4);
}
