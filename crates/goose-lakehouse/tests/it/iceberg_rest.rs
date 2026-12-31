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

use std::collections::BTreeMap;

use goose_io::LocationPolicy;
use goose_io::test_utils::auth::caller_identity;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_lakehouse::iceberg::rest_client::CommitTableRequest;
use goose_lakehouse::iceberg::rest_client::CreateTableRequest;
use goose_lakehouse::iceberg::rest_client::IcebergRestClient;
use goose_lakehouse::iceberg::rest_client::RestCatalogAuth;
use goose_lakehouse::iceberg::rest_client::TableIdentifier;
use goose_lakehouse::iceberg::rest_table::RestTable;
use goose_lakehouse::mounts::AuthMode;
use goose_lakehouse::mounts::MountSpec;
use goose_lakehouse::secrets::SecretRegistry;
use goose_lakehouse::secrets::SecretSpec;
use goose_lakehouse::test_utils::sigv4::SigV4Verifier;
use goose_lakehouse::test_utils::sigv4::signing_scope;
use goose_lakehouse::workspace::AuthSpec;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::compile_auth;
use serde_json::json;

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
    let (client, server) = exchange_server(exchanges).await;
    let bodies = tokio::spawn(async move {
        let requests = server.await.unwrap();
        requests.into_iter().map(|(_, body)| body).collect()
    });
    (client, bodies)
}

/// Serves `exchanges` as [`view_server`] does and returns the request heads and bodies.
async fn exchange_server(
    exchanges: Vec<(String, u16, String)>,
) -> (
    IcebergRestClient,
    tokio::task::JoinHandle<Vec<(String, String)>>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog");
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (request_line, status, body) in exchanges {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, payload) = read_request(&mut socket).await;
            assert_eq!(
                head.lines().next().unwrap(),
                format!("{request_line} HTTP/1.1")
            );
            respond(&mut socket, status, &body).await;
            requests.push((head, payload));
        }
        requests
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

const TABLES: &str = "/v1/catalog/namespaces/sales%1Feu/tables";
const SALES_EU: &str = "sales\u{1f}eu";

fn table_request(stage_create: bool) -> CreateTableRequest {
    CreateTableRequest {
        name: "orders".into(),
        location: Some("s3://lake/orders".into()),
        schema: json!({"type": "struct", "schema-id": 0, "fields": []}),
        partition_spec: Some(json!({"spec-id": 0, "fields": []})),
        write_order: None,
        stage_create,
        properties: BTreeMap::from([("owner".into(), "etl".into())]),
    }
}

fn commit_request() -> CommitTableRequest {
    CommitTableRequest {
        identifier: None,
        requirements: vec![json!({"type": "assert-table-uuid", "uuid": "u1"})],
        updates: vec![json!({"action": "set-location", "location": "s3://lake/orders"})],
    }
}

#[tokio::test]
async fn table_endpoints_send_the_documented_requests() {
    let loaded = json!({
        "metadata-location": "s3://lake/orders/metadata/v1.metadata.json",
        "metadata": {"table-uuid": "u1"},
        "config": {"s3.region": "us-east-1"},
    })
    .to_string();
    let namespaces = "/v1/catalog/namespaces";
    let (client, server) = exchange_server(vec![
        (format!("POST {namespaces}"), 200, "{}".into()),
        (format!("POST {TABLES}"), 200, loaded.clone()),
        (format!("POST {TABLES}"), 200, loaded.clone()),
        (format!("POST {TABLES}/orders"), 200, loaded),
        ("POST /v1/catalog/tables/rename".into(), 204, String::new()),
        (
            format!("DELETE {TABLES}/orders?purgeRequested=true"),
            204,
            String::new(),
        ),
        (
            format!("DELETE {TABLES}/orders?purgeRequested=false"),
            204,
            String::new(),
        ),
        (
            format!("DELETE {namespaces}/sales%1Feu"),
            204,
            String::new(),
        ),
    ])
    .await;
    let levels = ["sales".to_owned(), "eu".to_owned()];
    client
        .create_namespace(&levels, &BTreeMap::from([("owner".into(), "etl".into())]))
        .await
        .unwrap();
    for stage in [true, false] {
        let created = client.create_table(SALES_EU, &table_request(stage)).await;
        let created = created.unwrap();
        assert_eq!(created.metadata.unwrap()["table-uuid"], "u1");
        assert_eq!(created.config["s3.region"], "us-east-1");
    }
    let committed = client
        .commit_table(SALES_EU, "orders", &commit_request())
        .await
        .unwrap();
    assert!(committed.metadata_location.ends_with("v1.metadata.json"));
    assert_eq!(committed.metadata["table-uuid"], "u1");
    let id = |name: &str| TableIdentifier {
        namespace: levels.to_vec(),
        name: name.into(),
    };
    client
        .rename_table(&id("orders"), &id("bills"))
        .await
        .unwrap();
    client.drop_table(SALES_EU, "orders", true).await.unwrap();
    client.drop_table(SALES_EU, "orders", false).await.unwrap();
    client.drop_namespace(SALES_EU).await.unwrap();

    let requests = server.await.unwrap();
    let delegated: Vec<bool> = requests
        .iter()
        .map(|(head, _)| {
            head.to_ascii_lowercase()
                .contains("x-iceberg-access-delegation: vended-credentials")
        })
        .collect();
    assert_eq!(
        delegated,
        [false, true, true, false, false, false, false, false]
    );
    let bodies: Vec<serde_json::Value> = requests[..5]
        .iter()
        .map(|(_, body)| serde_json::from_str(body).unwrap())
        .collect();
    let create = |stage| {
        json!({
            "name": "orders",
            "location": "s3://lake/orders",
            "schema": {"type": "struct", "schema-id": 0, "fields": []},
            "partition-spec": {"spec-id": 0, "fields": []},
            "stage-create": stage,
            "properties": {"owner": "etl"},
        })
    };
    let commit = commit_request();
    assert_eq!(
        bodies,
        [
            json!({"namespace": levels, "properties": {"owner": "etl"}}),
            create(true),
            create(false),
            json!({
                "identifier": {"namespace": levels, "name": "orders"},
                "requirements": commit.requirements,
                "updates": commit.updates,
            }),
            json!({
                "source": {"namespace": levels, "name": "orders"},
                "destination": {"namespace": levels, "name": "bills"},
            }),
        ]
    );
}

#[tokio::test]
async fn commit_failures_tell_conflicts_rejections_and_unknown_outcomes_apart() {
    let error = r#"{"error":{"message":"rejected","type":"Exception","code":400}}"#;
    let cases = [
        (400, ErrorCode::InvalidSql),
        (403, ErrorCode::AccessDenied),
        (404, ErrorCode::TableNotFound),
        (409, ErrorCode::CasConflict),
        (422, ErrorCode::InvalidSql),
        (500, ErrorCode::CommitUnknown),
        (503, ErrorCode::CommitUnknown),
        (504, ErrorCode::CommitUnknown),
    ];
    // One exchange per case: no failure is retried by the client.
    let commit = |&(status, _): &(u16, _)| (format!("POST {TABLES}/orders"), status, error.into());
    let mut exchanges: Vec<_> = cases.iter().map(commit).collect();
    exchanges.push((format!("POST {TABLES}"), 500, error.into()));
    exchanges.push((format!("POST {TABLES}"), 500, error.into()));
    let (client, server) = exchange_server(exchanges).await;
    for (status, code) in cases {
        let error = client
            .commit_table(SALES_EU, "orders", &commit_request())
            .await
            .unwrap_err();
        assert_eq!(error.code, code, "{status}: {error}");
    }
    // Staging changes nothing, so only a real creation has an unknown outcome.
    for (stage, code) in [
        (true, ErrorCode::Transport),
        (false, ErrorCode::CommitUnknown),
    ] {
        let created = client.create_table(SALES_EU, &table_request(stage)).await;
        assert_eq!(created.unwrap_err().code, code);
    }
    server.await.unwrap();
}

#[tokio::test]
async fn only_a_refusal_of_staged_creation_falls_back_to_a_plain_creation() {
    let cases = [
        (400, "BadRequestException", None),
        (405, "", None),
        (406, "UnsupportedOperationException", None),
        (501, "", None),
        (400, "NoSuchNamespaceException", Some(ErrorCode::InvalidSql)),
        (400, "ValidationException", Some(ErrorCode::InvalidSql)),
        (403, "ForbiddenException", Some(ErrorCode::AccessDenied)),
        (
            403,
            "UnsupportedOperationException",
            Some(ErrorCode::AccessDenied),
        ),
        (
            404,
            "NoSuchNamespaceException",
            Some(ErrorCode::TableNotFound),
        ),
        (409, "AlreadyExistsException", Some(ErrorCode::CasConflict)),
    ];
    for (status, kind, expected) in cases {
        let body = json!({"error": {"message": "refused", "type": kind, "code": status}});
        let (client, server) =
            exchange_server(vec![(format!("POST {TABLES}"), status, body.to_string())]).await;
        let assigned = tokio::task::spawn_blocking(move || {
            let namespace = vec!["sales".to_owned(), "eu".to_owned()];
            goose_lakehouse::iceberg::rest_table::RestTable::new(client, namespace, "orders")
                .assigned_location(false)
        })
        .await
        .unwrap();
        server.await.unwrap();
        match (assigned, expected) {
            (Ok(location), None) => assert_eq!(location, ""),
            (Err(error), Some(code)) => {
                assert_eq!(error.code, code, "{status} {kind}: {error}");
                let detail = goose_io::error_detail::<goose_io::RestErrorDetail>(&error).unwrap();
                assert_eq!(
                    (detail.status, detail.error_type.as_deref()),
                    (status, Some(kind))
                );
            }
            (outcome, _) => panic!("{status} {kind}: {outcome:?}"),
        }
    }
}

#[tokio::test]
async fn failed_creation_never_drops_by_name() {
    for (uuid, committed) in [
        ("original", false),
        ("original", true),
        ("replacement", false),
    ] {
        let mut loaded = json!({
            "metadata-location": "s3://lake/orders/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2, "table-uuid": uuid, "location": "s3://lake/orders",
                "last-updated-ms": 1, "last-column-id": 1, "current-schema-id": 0,
                "schemas": [{"schema-id": 0, "fields": []}], "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}]
            }
        });
        if committed {
            loaded["metadata"]["snapshots"] = json!([{
                "snapshot-id": 1, "timestamp-ms": 2, "manifest-list": "s3://lake/orders/list.avro"
            }]);
        }
        let (client, server) = exchange_server(vec![
            (format!("GET {TABLES}/orders"), 200, loaded.to_string()),
            (format!("GET {TABLES}/orders"), 200, loaded.to_string()),
        ])
        .await;
        tokio::task::spawn_blocking(move || {
            let table = RestTable::new(client, vec!["sales".into(), "eu".into()], "orders");
            let result = table.created("original".into()).discard();
            if uuid == "original" && !committed {
                assert_eq!(result.unwrap_err().code, ErrorCode::CasConflict);
            } else {
                result.unwrap();
            }
            assert_eq!(table.load().unwrap().unwrap().metadata.table_uuid, uuid);
        })
        .await
        .unwrap();
        server.await.unwrap();
    }
}

#[tokio::test]
async fn expired_token_is_refreshed_once_before_a_commit_is_refused() {
    let token = |name: &str| json!({"access_token": name, "expires_in": 3600}).to_string();
    let committed = json!({"metadata-location": "s3://lake/v2.json", "metadata": {}}).to_string();
    let commit = format!("POST {TABLES}/orders");
    let oauth = "POST /v1/oauth/tokens".to_owned();
    let (client, server) = exchange_server(vec![
        (oauth.clone(), 200, token("first")),
        (commit.clone(), 401, "{}".into()),
        (oauth.clone(), 200, token("second")),
        (commit.clone(), 200, committed),
        (commit.clone(), 401, "{}".into()),
        (oauth, 200, token("third")),
        (commit, 401, "{}".into()),
    ])
    .await;
    let client = client.with_oauth_client_credentials("id", "test-value", None);
    let commit = commit_request();
    client
        .commit_table(SALES_EU, "orders", &commit)
        .await
        .unwrap();
    let refused = client.commit_table(SALES_EU, "orders", &commit).await;
    assert_eq!(refused.unwrap_err().code, ErrorCode::AuthRequired);
    let requests = server.await.unwrap();
    for (index, token) in [(1, "first"), (3, "second"), (4, "second"), (6, "third")] {
        assert!(requests[index].0.contains(&format!("Bearer {token}")));
    }
}

const KEY_ID: &str = "AKIDEXAMPLE";
const SECRET_KEY: &str = "secret/key+value";
const SESSION: &str = "session/token+value==";

fn verifier(service: &str, generation: &str) -> SigV4Verifier {
    SigV4Verifier {
        access_key_id: format!("{KEY_ID}{generation}"),
        secret_access_key: format!("{SECRET_KEY}{generation}"),
        session_token: Some(format!("{SESSION}{generation}")),
        region: "eu-west-1".into(),
        service: service.into(),
    }
}

/// An exchange that requires a signature by `verifier` over the received request. `{request}`
/// in the reply stands for that request.
struct SignedExchange {
    line: String,
    verifier: Option<SigV4Verifier>,
    status: u16,
    reply: String,
}

fn signed(
    line: impl Into<String>,
    verifier: &SigV4Verifier,
    status: u16,
    reply: impl ToString,
) -> SignedExchange {
    SignedExchange {
        line: line.into(),
        verifier: Some(verifier.clone()),
        status,
        reply: reply.to_string(),
    }
}

/// Serves `exchanges` in order and calls `after` with the index of each one.
async fn signed_server(
    exchanges: Vec<SignedExchange>,
    after: impl Fn(usize) + Send + 'static,
) -> (String, tokio::task::JoinHandle<Vec<(String, String)>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut requests = Vec::new();
        for (index, exchange) in exchanges.into_iter().enumerate() {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (head, body) = read_request(&mut socket).await;
            let line = head.lines().next().unwrap();
            assert_eq!(line, format!("{} HTTP/1.1", exchange.line));
            if let Some(verifier) = &exchange.verifier {
                assert_eq!(verifier.verify(&format!("{head}{body}")), Ok(()), "{line}");
            }
            let request = serde_json::Value::from(head.as_str()).to_string();
            let reply = exchange
                .reply
                .replace("{request}", request.trim_matches('"'));
            after(index);
            respond(&mut socket, exchange.status, &reply).await;
            requests.push((head, body));
        }
        requests
    });
    (endpoint, server)
}

fn static_secret() -> SecretSpec {
    let options = [
        ("type", "s3"),
        ("key_id", KEY_ID),
        ("secret", SECRET_KEY),
        ("session_token", SESSION),
        ("scope", "s3://lake/"),
    ];
    SecretSpec::new("aws", options.map(|(k, v)| (k.to_owned(), v.to_owned()))).unwrap()
}

fn signed_mount(endpoint: &str, service: &str, extra: &[(&str, &str)]) -> MountSpec {
    let options = [
        ("sigv4_region", "eu-west-1"),
        ("sigv4_service", service),
        ("secret", "aws"),
    ];
    let options = options.iter().chain(extra);
    MountSpec::new(
        endpoint,
        Some("lake".into()),
        options.map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        &LocationPolicy::default(),
    )
    .unwrap()
}

fn signed_client(endpoint: &str, service: &str, secret: SecretSpec) -> IcebergRestClient {
    let mut secrets = SecretRegistry::default();
    secrets.insert(secret);
    signed_mount(endpoint, service, &[("prefix", "catalog")])
        .rest_client(&secrets)
        .unwrap()
}

#[tokio::test]
async fn sigv4_signs_every_catalog_request() {
    let arn = "arn:aws:s3tables:eu-west-1:111122223333:bucket/lake";
    let encoded = "arn%3Aaws%3As3tables%3Aeu-west-1%3A111122223333%3Abucket%2Flake";
    let glue = "catalogs/111122223333:nested";
    let table = json!({
        "metadata-location": "s3://lake/orders/metadata/v1.metadata.json",
        "metadata": {"table-uuid": "u1"},
    });
    let view = load_view_result(VIEW_V1, &view_metadata(&["SELECT 1 AS id"]));
    for (service, warehouse, query, config, prefix) in [
        // S3 Tables advertises an encoded ARN as a default, and Glue a path as an override.
        (
            "s3tables",
            arn,
            encoded,
            json!({"defaults": {"prefix": encoded}, "overrides": {}}),
            encoded,
        ),
        (
            "glue",
            "111122223333:nested",
            "111122223333%3Anested",
            json!({"defaults": {"prefix": "unused"}, "overrides": {"prefix": glue}}),
            glue,
        ),
    ] {
        let by = verifier(service, "");
        let root = format!("/v1/{prefix}");
        let ns = format!("{root}/namespaces");
        let tables = format!("{ns}/sales%1Feu/tables");
        let views = format!("{ns}/sales/views");
        let none = String::new();
        let exchange = |line: String, status, reply: &dyn ToString| {
            signed(line, &by, status, reply.to_string())
        };
        let (endpoint, server) = signed_server(
            vec![
                exchange(format!("GET /v1/config?warehouse={query}"), 200, &config),
                exchange(
                    format!("GET {ns}"),
                    200,
                    &json!({"namespaces": [["a"]], "next-page-token": "b +/%&?"}),
                ),
                exchange(
                    format!("GET {ns}?pageToken=b%20%2B%2F%25%26%3F"),
                    200,
                    &json!({"namespaces": [["b"]]}),
                ),
                exchange(format!("POST {ns}"), 200, &json!({})),
                exchange(format!("POST {tables}"), 200, &table),
                exchange(format!("GET {tables}/orders"), 200, &table),
                exchange(format!("POST {tables}/orders"), 200, &table),
                exchange(format!("POST {root}/tables/rename"), 204, &none),
                exchange(
                    format!("DELETE {tables}/orders?purgeRequested=true"),
                    204,
                    &none,
                ),
                exchange(format!("DELETE {ns}/sales%1Feu"), 204, &none),
                exchange(format!("POST {views}"), 200, &view),
                exchange(format!("GET {views}/recent"), 200, &view),
                exchange(format!("DELETE {views}/recent"), 204, &none),
            ],
            |_| {},
        )
        .await;
        let mut secrets = SecretRegistry::default();
        secrets.insert(static_secret());
        let client = signed_mount(&endpoint, service, &[("warehouse", warehouse)])
            .rest_client(&secrets)
            .unwrap();

        assert_eq!(client.list_namespaces().await.unwrap(), [["a"], ["b"]]);
        let levels = ["sales".to_owned(), "eu".to_owned()];
        client
            .create_namespace(&levels, &BTreeMap::new())
            .await
            .unwrap();
        client
            .create_table(SALES_EU, &table_request(false))
            .await
            .unwrap();
        client.load_table(SALES_EU, "orders").await.unwrap();
        client
            .commit_table(SALES_EU, "orders", &commit_request())
            .await
            .unwrap();
        let id = |name: &str| TableIdentifier {
            namespace: levels.to_vec(),
            name: name.into(),
        };
        client
            .rename_table(&id("orders"), &id("bills"))
            .await
            .unwrap();
        client.drop_table(SALES_EU, "orders", true).await.unwrap();
        client.drop_namespace(SALES_EU).await.unwrap();
        client
            .create_view("sales", "recent", create_view_request("SELECT 1 AS id"))
            .await
            .unwrap();
        client.load_view("sales", "recent").await.unwrap();
        client.drop_view("sales", "recent").await.unwrap();

        // The signature covers the request for vended credentials.
        for (index, (head, _)) in server.await.unwrap().iter().enumerate() {
            let head = head.to_ascii_lowercase();
            let delegated = head.contains("x-iceberg-access-delegation: vended-credentials");
            assert_eq!(delegated, matches!(index, 4 | 5), "{head}");
            assert_eq!(
                delegated,
                head.contains(";x-iceberg-access-delegation, signature=")
            );
        }
    }
}

fn aws_error(code: &str) -> serde_json::Value {
    json!({"error": {"message": "refused", "type": code, "code": 403}})
}

#[tokio::test]
async fn sigv4_renews_rejected_chain_credentials_once() {
    let dir = TestDir::new("sigv4_profile");
    let path = dir.path().join("credentials");
    let write = |path: &std::path::Path, generation: usize| {
        let profile = format!(
            "[default]\naws_access_key_id={KEY_ID}{generation}\n\
             aws_secret_access_key={SECRET_KEY}{generation}\n\
             aws_session_token={SESSION}{generation}\n"
        );
        std::fs::write(path, profile).unwrap();
    };
    write(&path, 0);
    let commit = format!("POST {TABLES}/orders");
    let list = "GET /v1/catalog/namespaces";
    let by = |generation: &str| verifier("glue", generation);
    let committed = json!({"metadata-location": "s3://lake/v2.json", "metadata": {}});
    let expired = json!({"message": "The security token included in the request is expired"});
    let exchanges = vec![
        signed(&commit, &by("0"), 403, aws_error("ExpiredTokenException")),
        signed(&commit, &by("1"), 200, committed),
        // The renewed credential stays in use, and a second rejection is final.
        signed(list, &by("1"), 403, &expired),
        signed(list, &by("3"), 401, "{}"),
        // A denial, a wrong signature or a conflict is never repeated.
        signed(list, &by("3"), 403, aws_error("AccessDeniedException")),
        signed(list, &by("3"), 403, aws_error("SignatureDoesNotMatch")),
        signed(&commit, &by("3"), 409, aws_error("CommitFailedException")),
    ];
    let rotated = path.clone();
    let (endpoint, server) =
        signed_server(exchanges, move |index| write(&rotated, index + 1)).await;

    let mut host = GlobalContext::builder_from_host()
        .home_dir(dir.path().to_path_buf())
        .env("AWS_SHARED_CREDENTIALS_FILE", path.to_str().unwrap());
    for ambient in [
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_CONFIG_FILE",
        "AWS_PROFILE",
    ] {
        host = host.unset_env(ambient);
    }
    let host = host.build();
    host.scope(async {
        let auth = AuthSpec::AwsChain {
            internal: false,
            profile: None,
            region: None,
            endpoint: None,
            scope: None,
        };
        let secret = compile_auth("aws", &auth, &TrustPosture::TrustedHost).unwrap();
        let client = signed_client(&endpoint, "glue", secret.unwrap());
        client
            .commit_table(SALES_EU, "orders", &commit_request())
            .await
            .unwrap();
        for (code, reason) in [
            (ErrorCode::AuthRequired, "HTTP 401 (Unauthorized)"),
            (ErrorCode::AccessDenied, "HTTP 403 (AccessDenied)"),
            (ErrorCode::AccessDenied, "HTTP 403 (SignatureDoesNotMatch)"),
        ] {
            let error = client.list_namespaces().await.unwrap_err();
            assert_eq!(error.code, code, "{error}");
            let expected = format!("Iceberg REST returned {reason} Hint:");
            assert!(error.message.starts_with(&expected), "{error}");
            assert!(!error.message.contains("refused"), "{error}");
        }
        let conflict = client
            .commit_table(SALES_EU, "orders", &commit_request())
            .await;
        assert_eq!(conflict.unwrap_err().code, ErrorCode::CasConflict);
    })
    .await;
    server.await.unwrap();
}

#[tokio::test]
async fn sigv4_errors_never_quote_credentials_or_signatures() {
    let by = verifier("s3tables", "");
    let echo = format!("{SECRET_KEY} {{request}}");
    let list = "GET /v1/catalog/namespaces";
    let commit = format!("POST {TABLES}/orders");
    let quoting = |code: &str| {
        format!(r#"{{"error":{{"message":"{echo}","type":"{code}"}},"message":"{echo}"}}"#)
    };
    let (endpoint, server) = signed_server(
        vec![
            signed(list, &by, 403, quoting("SignatureDoesNotMatch")),
            signed(list, &by, 400, quoting(&echo)),
            signed(list, &by, 200, &echo),
            // A static credential cannot be renewed, but a late signature can be replaced.
            signed(list, &by, 403, quoting("ExpiredTokenException")),
            signed(list, &by, 403, quoting("RequestTimeTooSkewed")),
            signed(list, &by, 403, quoting("RequestTimeTooSkewed")),
            signed(&commit, &by, 500, quoting("InternalFailure")),
        ],
        |_| {},
    )
    .await;
    let client = signed_client(&endpoint, "s3tables", static_secret());
    let mut errors = Vec::new();
    for code in [
        ErrorCode::AccessDenied,
        ErrorCode::InvalidSql,
        ErrorCode::DataCorruption,
        ErrorCode::AuthRequired,
        ErrorCode::AuthRequired,
    ] {
        let error = client.list_namespaces().await.unwrap_err();
        assert_eq!(error.code, code, "{error}");
        errors.push(error);
    }
    let error = client
        .commit_table(SALES_EU, "orders", &commit_request())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::CommitUnknown);
    errors.push(error);

    let requests = server.await.unwrap();
    let signatures: Vec<&str> = requests
        .iter()
        .map(|(head, _)| head.split_once("Signature=").unwrap().1)
        .map(|rest| rest.lines().next().unwrap())
        .collect();
    for text in errors
        .iter()
        .map(|error| format!("{error} {error:?}"))
        .chain([format!("{client:?} {:?}", static_secret())])
    {
        for secret in [KEY_ID, SECRET_KEY, SESSION, "AWS4-HMAC-SHA256"]
            .iter()
            .chain(&signatures)
        {
            assert!(!text.contains(secret), "{text}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigv4_uses_the_role_a_caller_assumes() {
    let expires = GlobalContext::current().now_unix_secs() as u64 + 3600;
    let grant = |generation: &str| SignedExchange {
        line: "POST /sts".into(),
        verifier: None,
        status: 200,
        reply: format!(
            "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>\
             <AccessKeyId>{KEY_ID}{generation}</AccessKeyId>\
             <SecretAccessKey>{SECRET_KEY}{generation}</SecretAccessKey>\
             <SessionToken>{SESSION}{generation}</SessionToken>\
             <Expiration>2099-01-01T00:00:00Z</Expiration>\
             </Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>"
        ),
    };
    let load = "GET /v1/catalog/namespaces/sales/tables/orders";
    let metadata = "s3://lake/orders/metadata/v1.metadata.json";
    let mut table = json!({
        "metadata-location": metadata,
        "metadata": {"location": "s3://lake/orders"},
    });
    let bare = table.clone();
    table["storage-credentials"] = json!([{"prefix": "s3://lake", "config": {
        "s3.access-key-id": "vended", "s3.secret-access-key": "test-value",
    }}]);
    let by = |generation: &str| verifier("s3tables", generation);
    let (endpoint, server) = signed_server(
        vec![
            grant("a"),
            signed(load, &by("a"), 403, aws_error("ExpiredTokenException")),
            grant("b"),
            signed(load, &by("b"), 200, table),
            signed(load, &by("b"), 200, bare),
        ],
        |_| {},
    )
    .await;
    let delegation = |scope: &str| {
        BTreeMap::from(
            [
                ("role_arn", "arn:aws:iam::111122223333:role/reader"),
                ("region", "us-east-1"),
                ("sts_endpoint", &format!("{endpoint}/sts")),
                ("scope", scope),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        )
    };
    let mount = |scope: &str| {
        MountSpec::new(
            endpoint.as_str(),
            Some("lake".into()),
            [
                ("prefix", "catalog"),
                ("sigv4_region", "eu-west-1"),
                ("sigv4_service", "s3tables"),
            ]
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
            &LocationPolicy::default(),
        )
        .unwrap()
        .with_delegation(AuthMode::OidcSts, delegation(scope))
        .unwrap()
    };
    let lake = mount("s3://lake/");
    let secrets = SecretRegistry::default();
    let anonymous = lake.rest_client(&secrets).unwrap_err();
    assert_eq!(anonymous.code, ErrorCode::AuthRequired);

    let caller = caller_identity("reader", "caller-jwt", expires);
    let client = lake.rest_client_for(&secrets, Some(&caller)).unwrap();
    let (location, vended) = client.load_registration("sales", "orders").await.unwrap();
    let entry = &vended.to_wire_entries()[0];
    assert_eq!(
        (location.as_str(), entry.0.as_str()),
        (metadata, "s3://lake/orders")
    );
    assert!(entry.2.is_some_and(|end| end <= expires as i64 * 1000));

    // Without vended credentials the caller's role reaches the files of this table only.
    let (_, none) = client.load_registration("sales", "orders").await.unwrap();
    assert!(none.is_empty());
    for location in [metadata, "s3://lake/orders"] {
        let own = lake.delegated_storage(Some(&caller), location).unwrap();
        let grant = own
            .for_location_now("s3://lake/orders/data/1.parquet")
            .unwrap();
        assert_eq!(grant.config["s3.access-key-id"], format!("{KEY_ID}b"));
        assert!(
            own.lookup_location_now("s3://lake/other/1.parquet")
                .is_err()
        );
    }
    for (mount, location) in [
        (mount("s3://elsewhere/"), metadata),
        (lake, "/tmp/orders/metadata/v1.metadata.json"),
    ] {
        let error = mount.delegated_storage(Some(&caller), location);
        assert_eq!(error.unwrap_err().code, ErrorCode::AuthRequired);
    }
    server.await.unwrap();
}

#[test]
fn sigv4_scope_comes_from_the_mount_the_endpoint_or_the_credentials() {
    for (endpoint, region, service, credentials, expected) in [
        (
            "https://s3tables.us-west-2.amazonaws.com/iceberg",
            None,
            None,
            Some("us-east-1"),
            ("us-west-2", "s3tables"),
        ),
        (
            "https://glue-fips.us-gov-west-1.amazonaws.com/iceberg",
            None,
            None,
            None,
            ("us-gov-west-1", "glue"),
        ),
        (
            "https://vpce-1.glue.eu-west-1.vpce.amazonaws.com/iceberg",
            None,
            None,
            None,
            ("eu-west-1", "glue"),
        ),
        (
            "https://abc.execute-api.cn-north-1.amazonaws.com.cn/prod",
            Some("cn-northwest-1"),
            Some("custom"),
            None,
            ("cn-northwest-1", "custom"),
        ),
        (
            "https://glue.us-west-2.example.com",
            None,
            None,
            Some("us-east-1"),
            ("us-east-1", "execute-api"),
        ),
    ] {
        let (r, s) = signing_scope(endpoint, region, service, credentials).unwrap();
        assert_eq!((r.as_str(), s.as_str()), expected, "{endpoint}");
    }
    for (region, service) in [(None, None), (Some("EU"), None), (Some("a"), Some("a/b"))] {
        let error = signing_scope("https://lake.example", region, service, None).unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql);
    }
}

#[test]
fn sigv4_options_require_a_catalog_and_aws_credentials() {
    let options = |kind: &str| {
        [("type", kind), ("sigv4_service", "glue")].map(|(k, v)| (k.to_owned(), v.to_owned()))
    };
    let policy = LocationPolicy::default();
    for (source, kind) in [("/data", "directory"), ("tpch", "sample")] {
        let error = MountSpec::new(source, None, options(kind), &policy).unwrap_err();
        assert!(error.message.contains("SigV4"), "{error}");
    }
    let endpoint = "https://glue.us-east-1.amazonaws.com/iceberg";
    let mount = MountSpec::new(endpoint, None, options("iceberg_rest"), &policy).unwrap();
    let error = mount.rest_client(&SecretRegistry::default()).unwrap_err();
    assert_eq!(error.code, ErrorCode::AuthRequired);
    let bearer = [("type", "bearer"), ("token", "test-value")];
    let bearer = bearer.map(|(k, v)| (k.to_owned(), v.to_owned()));
    let mut secrets = SecretRegistry::default();
    secrets.insert(SecretSpec::new("aws", bearer).unwrap());
    let error = signed_mount(endpoint, "glue", &[]).rest_client(&secrets);
    assert_eq!(error.unwrap_err().code, ErrorCode::AuthRequired);
}
