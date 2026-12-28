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

//! Writes and maintenance of tables in an Iceberg REST catalog, from SQL to the commits that
//! an in-memory catalog checks and applies.

use std::collections::HashMap;
use std::sync::Arc;

use asyncband::shutdown::Shutdown;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_io::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use goose_io::test_utils::aws_credentials::sigv4::SigV4Verifier;
use goose_ir::ErrorCode;
use serde_json::Value;
use serde_json::json;

use crate::common;
use crate::common::mock_rest::CommitFault;
use crate::common::mock_rest::MockIcebergRestServer;
use crate::common::mock_rest::MockRestCatalog;
use crate::common::mock_rest::TableStorage;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;

const BUCKET: &str = "rest-writes";
const ACCESS_KEY: &str = "vended-ak";
const SECRET_KEY: &str = "vended-sk";
const SESSION_TOKEN: &str = "vended-token";

/// A catalog whose tables live in an object store that only accepts the vended credentials.
struct Lake {
    catalog: Arc<MockRestCatalog>,
    server: MockIcebergRestServer,
    objects: Arc<MockS3Server>,
    endpoint: String,
    shutdown: Shutdown,
}

impl Lake {
    async fn start(vend: bool) -> Self {
        Self::start_signed(vend, None).await
    }

    /// Starts a catalog that, with a `signer`, only serves requests signed by it.
    async fn start_signed(vend: bool, signer: Option<SigV4Verifier>) -> Self {
        let objects = Arc::new(MockS3Server::new(HashMap::new()));
        let (addr, shutdown, _) = common::mock_s3::start(
            Arc::clone(&objects),
            BUCKET,
            Some((ACCESS_KEY, SESSION_TOKEN)),
        )
        .await;
        let endpoint = format!("http://{addr}");
        let credentials = vend.then(|| {
            json!({
                "s3.access-key-id": ACCESS_KEY,
                "s3.secret-access-key": SECRET_KEY,
                "s3.session-token": SESSION_TOKEN,
                "s3.region": "us-east-1",
                "s3.endpoint": endpoint,
                "s3.path-style-access": "true",
            })
        });
        let storage = TableStorage::S3 {
            server: Arc::clone(&objects),
            bucket: BUCKET,
            credentials: credentials.into(),
        };
        let catalog = match signer {
            Some(signer) => MockRestCatalog::signed(storage, signer),
            None => MockRestCatalog::new(storage),
        };
        let server = catalog.start().await;
        Self {
            catalog,
            server,
            objects,
            endpoint,
            shutdown,
        }
    }

    /// Credentials of the workspace, for a catalog that vends none.
    fn storage_auth(&self) -> String {
        format!(
            r#"[auth.storage]
type="s3"
access_key_id.literal="{ACCESS_KEY}"
secret_access_key.literal="{SECRET_KEY}"
session_token.literal="{SESSION_TOKEN}"
endpoint="{}"
region="us-east-1"
url_style="path""#,
            self.endpoint
        )
    }

    fn client(&self) -> Client {
        Client::attach(&self.server, "")
    }

    fn data_files(&self) -> Vec<String> {
        let mut keys = self.objects.keys_with_prefix("warehouse/");
        keys.retain(|key| key.ends_with(".parquet"));
        keys
    }

    fn snapshots(&self, table: &str) -> usize {
        let (_, metadata) = self.catalog.table("sales", table).unwrap();
        metadata["snapshots"].as_array().unwrap().len()
    }
}

impl Drop for Lake {
    fn drop(&mut self) {
        self.shutdown.request_shutdown();
    }
}

#[derive(Clone)]
struct Client(ControlPlane);

impl Client {
    /// An engine with the catalog attached as `lake`.
    fn attach(server: &MockIcebergRestServer, extra: &str) -> Self {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            mode: "coordinator".into(),
            scale_out_threshold_bytes: 0,
            num_threads: 2,
            ..Default::default()
        });
        let workspace = common::workspace(&format!(
            "[catalogs.lake]\ntype=\"iceberg_rest\"\nuri=\"http://{}\"\nread_only=false\n{extra}",
            server.addr
        ));
        control.reload_workspace(None, Some(&workspace)).unwrap();
        Self(control.session_overlay())
    }

    fn run(&self, sql: &str) -> exn::Result<Vec<Vec<Value>>, ControlError> {
        self.0.execute_sql(sql, Some(1000)).map(|out| out.rows)
    }

    #[track_caller]
    fn ok(&self, sql: &str) -> Vec<Vec<Value>> {
        self.run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    }

    #[track_caller]
    fn fails(&self, sql: &str, code: ErrorCode) -> String {
        match self.run(sql) {
            Ok(rows) => panic!("{sql} returned {rows:?}"),
            Err(error) => {
                assert_eq!(error.code, code, "{sql}: {error:?}");
                error.message.clone()
            }
        }
    }

    #[track_caller]
    fn ids(&self, table: &str) -> Vec<i64> {
        self.ok(&format!("SELECT id FROM {table} ORDER BY id"))
            .iter()
            .map(|row| row[0].as_i64().unwrap())
            .collect()
    }
}

/// Runs blocking SQL beside the servers of the test.
async fn blocking(test: impl FnOnce() + Send + 'static) {
    tokio::task::spawn_blocking(test).await.unwrap();
}

/// Every statement of a table's life. `table` inspects the catalog's copy of its metadata.
fn check_lifecycle(client: &Client, catalog: &MockRestCatalog) {
    let table = |name: &str| catalog.table("sales", name);
    let count = |metadata: &Value, key: &str| metadata[key].as_array().unwrap().len();

    // Planning alone changes nothing, not even the namespace.
    client.fails(
        "EXPLAIN CREATE TABLE lake.sales.orders AS SELECT 1 AS id",
        ErrorCode::TableNotFound,
    );
    assert!(catalog.namespaces().is_empty());

    client.ok("CREATE TABLE lake.sales.orders (id BIGINT, region VARCHAR)");
    assert_eq!(catalog.namespaces(), ["sales"]);
    let (_, created) = table("orders").unwrap();
    assert!(client.ids("lake.sales.orders").is_empty());
    client.ok("CREATE TABLE IF NOT EXISTS lake.sales.orders (id BIGINT)");
    client.fails(
        "CREATE TABLE lake.sales.orders (id BIGINT)",
        ErrorCode::InvalidSql,
    );
    assert_eq!(table("orders").unwrap().1, created);

    client.ok("INSERT INTO lake.sales.orders VALUES (1, 'eu'), (2, 'us')");
    client.ok("INSERT INTO lake.sales.orders VALUES (3, 'eu')");
    assert_eq!(client.ids("lake.sales.orders"), [1, 2, 3]);
    client.ok("INSERT OVERWRITE lake.sales.orders VALUES (10, 'eu')");
    assert_eq!(client.ids("lake.sales.orders"), [10]);
    for id in 11..14 {
        client.ok(&format!(
            "INSERT INTO lake.sales.orders VALUES ({id}, 'us')"
        ));
    }
    let (_, written) = table("orders").unwrap();
    assert_eq!(count(&written, "snapshots"), 6);

    let compacted = client.ok("OPTIMIZE lake.sales.orders");
    let (_, metadata) = table("orders").unwrap();
    assert_eq!(count(&metadata, "snapshots"), 7, "{compacted:?}");
    let replace = metadata["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(replace["summary"]["operation"], "replace");
    assert_eq!(replace["summary"]["total-data-files"], "1");
    client.ok(
        "OPTIMIZE lake.sales.orders WITH (MANIFESTS TRUE, EXPIRE_SNAPSHOTS TRUE, \
         RETAIN_LAST 1, OLDER_THAN '0s')",
    );
    let (_, metadata) = table("orders").unwrap();
    assert_eq!(count(&metadata, "snapshots"), 1);
    assert_eq!(metadata["table-uuid"], created["table-uuid"]);
    client.ok("OPTIMIZE lake.sales.orders WITH (REMOVE_ORPHANS TRUE)");
    assert_eq!(client.ids("lake.sales.orders"), [10, 11, 12, 13]);

    // Creation from a query is one commit, and replacement keeps the table and its history.
    client.ok("CREATE TABLE lake.sales.totals PARTITION BY (region) \
         AS SELECT id, region FROM lake.sales.orders");
    let (_, totals) = table("totals").unwrap();
    assert_eq!(client.ids("lake.sales.totals"), [10, 11, 12, 13]);
    assert_eq!(count(&totals["partition-specs"][0], "fields"), 1);
    client.fails(
        "CREATE TABLE lake.sales.totals AS SELECT 1 AS id",
        ErrorCode::InvalidSql,
    );
    client.ok("CREATE OR REPLACE TABLE lake.sales.totals AS SELECT 7 AS id, 'x' AS note");
    assert_eq!(
        client.ok("SELECT * FROM lake.sales.totals"),
        [[json!(7), json!("x")]]
    );
    let (_, replaced) = table("totals").unwrap();
    assert_eq!(replaced["table-uuid"], totals["table-uuid"]);
    assert_eq!(replaced["location"], totals["location"]);
    assert_eq!(count(&replaced, "schemas"), 2);
    client.ok("CREATE OR REPLACE TABLE lake.sales.totals (id BIGINT)");
    assert!(client.ids("lake.sales.totals").is_empty());
    client.ok("CREATE OR REPLACE TABLE lake.sales.fresh AS SELECT 5 AS id");
    assert_eq!(client.ids("lake.sales.fresh"), [5]);

    for name in ["orders", "totals", "fresh"] {
        let purge = if name == "orders" { "PURGE" } else { "" };
        client.ok(&format!("DROP TABLE lake.sales.{name} {purge}"));
        assert!(table(name).is_none());
        client.ok(&format!("DROP TABLE IF EXISTS lake.sales.{name}"));
        client.fails(
            &format!("DROP TABLE lake.sales.{name}"),
            ErrorCode::TableNotFound,
        );
    }
    client.fails("SELECT * FROM lake.sales.orders", ErrorCode::TableNotFound);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_complete_their_lifecycle_in_every_kind_of_storage() {
    // Vended credentials reach the workers that write and compact.
    let lake = Lake::start(true).await;
    let client = lake.client();
    let distributed = client.clone();
    let catalog = Arc::clone(&lake.catalog);
    let mut worker = common::start_local_worker(2);
    let addr = worker.addr();
    blocking(move || {
        distributed
            .0
            .register_worker("w1".into(), addr, None, 2)
            .unwrap();
        check_lifecycle(&distributed, &catalog);
    })
    .await;
    worker.stop();
    let left = lake.objects.keys_with_prefix("warehouse/sales/orders");
    assert!(left.is_empty(), "purged: {left:?}");

    // Without vended credentials the workspace supplies them.
    let lake = Lake::start(false).await;
    let client = Client::attach(&lake.server, &lake.storage_auth());
    let catalog = Arc::clone(&lake.catalog);
    blocking(move || check_lifecycle(&client, &catalog)).await;

    let dir = TestDir::new("rest-writes");
    let catalog = MockRestCatalog::new(TableStorage::Local(dir.path().to_path_buf()));
    let server = catalog.start().await;
    let client = Client::attach(&server, "");
    blocking(move || check_lifecycle(&client, &catalog)).await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symlinked_local_rest_storage_completes_lifecycle() {
    let dir = TestDir::new("rest-writes-symlink");
    let real = dir.path().join("real");
    let link = dir.path().join("link");
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let catalog = MockRestCatalog::new(TableStorage::Local(link));
    let server = catalog.start().await;
    let client = Client::attach(&server, "");
    blocking(move || check_lifecycle(&client, &catalog)).await;
}

const APPEND: &str = "INSERT INTO lake.sales.t VALUES (100)";
const OVERWRITE: &str = "INSERT OVERWRITE lake.sales.t VALUES (100)";
const COMPACT: &str = "OPTIMIZE lake.sales.t";
const MANIFESTS: &str = "OPTIMIZE lake.sales.t WITH (MANIFESTS TRUE)";
const EXPIRE: &str =
    "OPTIMIZE lake.sales.t WITH (EXPIRE_SNAPSHOTS TRUE, RETAIN_LAST 1, OLDER_THAN '0s')";

/// Recreates `lake.sales.t` with the rows 1, 2 and 3 in one file and snapshot each.
fn seed(client: &Client, lake: &Lake) {
    client.ok("DROP TABLE IF EXISTS lake.sales.t PURGE");
    client.ok("CREATE TABLE lake.sales.t (id BIGINT)");
    for id in 1..4 {
        client.ok(&format!("INSERT INTO lake.sales.t VALUES ({id})"));
    }
    lake.catalog.take_commits();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conflicting_commits_rebase_or_fail_without_damage() {
    let lake = Lake::start(true).await;
    let (client, rival) = (lake.client(), lake.client());
    blocking(move || {
        // Appends and maintenance move onto the snapshot of a concurrent append.
        for (sql, expected) in [
            (APPEND, vec![1, 2, 3, 50, 100]),
            (COMPACT, vec![1, 2, 3, 50]),
            (MANIFESTS, vec![1, 2, 3, 50]),
            (EXPIRE, vec![1, 2, 3, 50]),
        ] {
            seed(&client, &lake);
            let racing = rival.clone();
            lake.catalog.inject([CommitFault::Race(Box::new(move || {
                racing.ok("INSERT INTO lake.sales.t VALUES (50)");
            }))]);
            client.ok(sql);
            assert_eq!(lake.catalog.take_commits(), 3, "{sql}");
            assert_eq!(client.ids("lake.sales.t"), expected, "{sql}");
            assert_eq!(rival.ids("lake.sales.t"), expected, "{sql}");
        }

        // A write that depends on the snapshot it was bound to, and any write to another table of
        // the same name, conflict for good.
        for (sql, racing_sql, expected) in [
            (
                OVERWRITE,
                vec!["INSERT INTO lake.sales.t VALUES (50)"],
                vec![1, 2, 3, 50],
            ),
            (
                "INSERT INTO lake.sales.t WITH ('expected_snapshot_id'='$current') VALUES (100)",
                vec!["INSERT INTO lake.sales.t VALUES (50)"],
                vec![1, 2, 3, 50],
            ),
            (
                "CREATE OR REPLACE TABLE lake.sales.t AS SELECT 100 AS id",
                vec!["INSERT INTO lake.sales.t VALUES (50)"],
                vec![1, 2, 3, 50],
            ),
            (
                APPEND,
                vec![
                    "DROP TABLE lake.sales.t",
                    "CREATE TABLE lake.sales.t (id BIGINT)",
                ],
                vec![],
            ),
            (
                COMPACT,
                vec![
                    "DROP TABLE lake.sales.t",
                    "CREATE TABLE lake.sales.t (id BIGINT)",
                ],
                vec![],
            ),
            (
                COMPACT,
                vec!["INSERT OVERWRITE lake.sales.t VALUES (60)"],
                vec![60],
            ),
        ] {
            seed(&client, &lake);
            let racing = rival.clone();
            let rival_commits = racing_sql
                .iter()
                .filter(|sql| sql.starts_with("INSERT"))
                .count();
            lake.catalog.inject([CommitFault::Race(Box::new(move || {
                for sql in racing_sql {
                    racing.ok(sql);
                }
            }))]);
            let (_, metadata) = lake.catalog.table("sales", "t").unwrap();
            let current = metadata["current-snapshot-id"].to_string();
            let msg = client.fails(&sql.replace("$current", &current), ErrorCode::CasConflict);
            if sql.contains("expected_snapshot_id") {
                assert!(
                    msg.starts_with(&format!(
                        "CAS precondition failed: expected version {current}, found version "
                    )) && !msg.contains("Some(")
                        && !msg.contains("None")
                        && !msg.contains("Iceberg"),
                    "unexpected REST CAS precondition conflict message: {msg}"
                );
            }
            assert_eq!(lake.catalog.take_commits(), 1 + rival_commits, "{sql}");
            assert_eq!(rival.ids("lake.sales.t"), expected, "{sql}");
        }
        assert_eq!(
            client.fails(
                "OPTIMIZE TABLE lake.sales.missing_tbl",
                ErrorCode::TableNotFound
            ),
            "Table 'lake.sales.missing_tbl' not found"
        );

        // A conflict that never clears ends after a bounded number of commits.
        seed(&client, &lake);
        let (before, files) = (lake.catalog.table("sales", "t"), lake.data_files());
        for (sql, attempts) in [
            (APPEND, MAX_COMMIT_ATTEMPTS),
            (COMPACT, MAX_COMMIT_ATTEMPTS),
            (MANIFESTS, MAX_COMMIT_ATTEMPTS),
            (EXPIRE, MAX_COMMIT_ATTEMPTS),
            (OVERWRITE, 1),
        ] {
            let conflicts = std::iter::repeat_with(|| CommitFault::Reject(409));
            lake.catalog.inject(conflicts.take(2 * MAX_COMMIT_ATTEMPTS));
            client.fails(sql, ErrorCode::CasConflict);
            assert_eq!(lake.catalog.take_commits(), attempts, "{sql}");
            assert_eq!(lake.catalog.table("sales", "t"), before, "{sql}");
            assert_eq!(lake.data_files(), files, "{sql} leaves no files behind");
        }
        client.ok(APPEND);
        assert_eq!(client.ids("lake.sales.t"), [1, 2, 3, 100]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_and_unconfirmed_commits_are_sent_once() {
    let lake = Lake::start(true).await;
    let client = lake.client();
    blocking(move || {
        seed(&client, &lake);
        let (before, files) = (lake.catalog.table("sales", "t"), lake.data_files());
        for (status, code) in [
            (400, ErrorCode::InvalidSql),
            (403, ErrorCode::AccessDenied),
            (404, ErrorCode::TableNotFound),
        ] {
            for sql in [
                APPEND,
                OVERWRITE,
                COMPACT,
                EXPIRE,
                "CREATE TABLE lake.sales.u AS SELECT 1 AS id",
                "CREATE OR REPLACE TABLE lake.sales.t AS SELECT 1 AS id",
            ] {
                lake.catalog.inject([CommitFault::Reject(status)]);
                client.fails(sql, code);
                assert_eq!(lake.catalog.take_commits(), 1, "{status} for {sql}");
                assert_eq!(
                    lake.catalog.table("sales", "t"),
                    before,
                    "{status} for {sql}"
                );
                assert!(lake.catalog.table("sales", "u").is_none());
                assert_eq!(lake.data_files(), files, "{status} for {sql}");
            }
        }

        // The table shows that a commit landed although its response was lost.
        lake.catalog.inject([CommitFault::LoseResponse]);
        client.ok(APPEND);
        assert_eq!(lake.catalog.take_commits(), 1);
        assert_eq!(client.ids("lake.sales.t"), [1, 2, 3, 100]);
        assert_eq!(lake.snapshots("t"), 4);

        // Otherwise the outcome stays unknown, and the files of the write stay in place.
        let files = lake.data_files().len();
        lake.catalog.inject([CommitFault::Reject(503)]);
        client.fails(APPEND, ErrorCode::CommitUnknown);
        assert_eq!(lake.catalog.take_commits(), 1);
        assert_eq!(client.ids("lake.sales.t"), [1, 2, 3, 100]);
        assert_eq!(lake.data_files().len(), files + 1);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_complete_their_lifecycle_in_catalogs_that_require_aws_signatures() {
    let signer = |service: &str, key: &str, secret: &str, token: &str| SigV4Verifier {
        access_key_id: key.into(),
        secret_access_key: secret.into(),
        session_token: Some(token.into()),
        region: "eu-west-1".into(),
        service: service.into(),
    };
    let catalog = |region: &str, service: &str, auth: &str| {
        format!(
            "warehouse=\"lake\"\nauth=\"{auth}\"\nsigv4_region=\"{region}\"\n\
             sigv4_service=\"{service}\"\n"
        )
    };
    let other = |name: &str| {
        format!(
            r#"
[auth.{name}]
type="s3"
access_key_id.literal="signer-ak"
secret_access_key.literal="signer-sk"
session_token.literal="signer-token"
region="us-east-1"
"#
        )
    };

    // The catalog vends storage credentials, which its signer has no access to.
    let by = signer("glue", "signer-ak", "signer-sk", "signer-token");
    let glue = Lake::start_signed(true, Some(by)).await;
    let auth = other("signer");
    let extra = catalog("eu-west-1", "glue", "signer") + &auth;
    let client = Client::attach(&glue.server, &extra);
    let state = Arc::clone(&glue.catalog);
    let misdirected = catalog("us-east-1", "glue", "signer") + &auth;
    let misdirected = Client::attach(&glue.server, &misdirected);
    blocking(move || {
        check_lifecycle(&client, &state);

        let message = misdirected.fails("SHOW TABLES FROM lake.sales", ErrorCode::AccessDenied);
        assert!(message.contains("SignatureDoesNotMatch"), "{message}");
        let catalogs = format!("{:?}", client.ok("SHOW CATALOGS"));
        for text in [message, catalogs] {
            for secret in ["signer-", "AWS4-HMAC-SHA256", "Signature="] {
                assert!(!text.contains(secret), "{text}");
            }
        }
    })
    .await;

    // Without vended credentials the signer of the catalog also reads and writes its tables,
    // whatever other credentials the workspace holds.
    let by = signer("s3tables", ACCESS_KEY, SECRET_KEY, SESSION_TOKEN);
    let tables = Lake::start_signed(false, Some(by)).await;
    let extra = catalog("eu-west-1", "s3tables", "storage")
        + &tables.storage_auth()
        + &other("aaa")
        + &other("zzz");
    let client = Client::attach(&tables.server, &extra);
    let state = Arc::clone(&tables.catalog);
    blocking(move || check_lifecycle(&client, &state)).await;
    let left = tables.objects.keys_with_prefix("warehouse/sales/orders");
    assert!(left.is_empty(), "purged: {left:?}");
}
