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

//! Schema DDL, `ALTER TABLE`, table replacement and `day` partitions in every Iceberg catalog.

use std::collections::HashMap;
use std::sync::Arc;

use asyncband::shutdown::Shutdown;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::TableAccess;
use goose_control::TableAuthorizer;
use goose_control::TableResource;
use goose_io::auth::Principal;
use goose_ir::ErrorCode;
use goose_lakehouse::test_utils::sigv4::SigV4Verifier;
use serde_json::Value;
use serde_json::json;

use crate::common;
use crate::common::mock_rest::CommitFault;
use crate::common::mock_rest::MockIcebergRestServer;
use crate::common::mock_rest::MockRestCatalog;
use crate::common::mock_rest::TableStorage;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;

/// The storage or server behind the catalog `lake`.
enum Backend {
    Directory(TestDir),
    S3 {
        objects: Arc<MockS3Server>,
        _shutdown: Shutdown,
    },
    Rest {
        catalog: Arc<MockRestCatalog>,
        dir: TestDir,
        _server: MockIcebergRestServer,
    },
}

struct Lake {
    backend: Backend,
    workspace: String,
    control: ControlPlane,
}

fn control(workspace: &str) -> ControlPlane {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        ..Default::default()
    });
    control
        .reload_workspace(None, Some(&common::workspace(workspace)))
        .unwrap();
    control.session_overlay()
}

impl Lake {
    fn new(backend: Backend, workspace: String) -> Self {
        Self {
            control: control(&workspace),
            backend,
            workspace,
        }
    }

    fn directory() -> Self {
        let dir = TestDir::new("iceberg-ddl");
        let workspace = format!(
            "[catalogs.lake]\ntype=\"iceberg\"\nuri='{}'\nread_only=false\n",
            dir.path().display()
        );
        Self::new(Backend::Directory(dir), workspace)
    }

    async fn s3() -> Self {
        let objects = Arc::new(MockS3Server::new(HashMap::new()));
        let (addr, shutdown, _) = common::mock_s3::start(Arc::clone(&objects), "b", None).await;
        let workspace = format!(
            r#"[auth.s]
type="s3"
scope="s3://b"
region="us-east-1"
endpoint="http://{addr}"
url_style="path"
access_key_id.literal="ak"
secret_access_key.literal="sk"
[catalogs.lake]
type="iceberg"
uri="s3://b/warehouse"
auth="s"
read_only=false
"#
        );
        let backend = Backend::S3 {
            objects,
            _shutdown: shutdown,
        };
        Self::new(backend, workspace)
    }

    async fn rest(owns_storage: bool, signer: Option<SigV4Verifier>) -> Self {
        let dir = TestDir::new("iceberg-ddl-rest");
        let storage = TableStorage::Local(dir.path().to_path_buf());
        let auth = signer.as_ref().map_or_else(String::new, |signer| {
            format!(
                r#"warehouse="lake"
auth="signer"
sigv4_region="{}"
sigv4_service="{}"
[auth.signer]
type="s3"
access_key_id.literal="{}"
secret_access_key.literal="{}"
region="us-east-1"
"#,
                signer.region, signer.service, signer.access_key_id, signer.secret_access_key
            )
        });
        let catalog = if owns_storage {
            MockRestCatalog::owning_storage(storage, signer)
        } else {
            MockRestCatalog::new(storage)
        };
        let server = catalog.start().await;
        let workspace = format!(
            "[catalogs.lake]\ntype=\"iceberg_rest\"\nuri=\"http://{}\"\nread_only=false\n{auth}",
            server.addr
        );
        let backend = Backend::Rest {
            catalog,
            dir,
            _server: server,
        };
        Self::new(backend, workspace)
    }

    fn is_rest(&self) -> bool {
        matches!(self.backend, Backend::Rest { .. })
    }

    fn catalog(&self) -> &MockRestCatalog {
        match &self.backend {
            Backend::Rest { catalog, .. } => catalog,
            _ => panic!("not a REST catalog"),
        }
    }

    /// Every data file in storage, whichever table it belongs to.
    fn data_files(&self) -> usize {
        fn walk(dir: &std::path::Path) -> usize {
            let entries = std::fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
            entries
                .map(|path| match path.is_dir() {
                    true => walk(&path),
                    false => usize::from(path.extension().is_some_and(|e| e == "parquet")),
                })
                .sum()
        }
        match &self.backend {
            Backend::Directory(dir) | Backend::Rest { dir, .. } => walk(dir.path()),
            Backend::S3 { objects, .. } => {
                let keys = objects.keys_with_prefix("warehouse/");
                keys.iter().filter(|key| key.ends_with(".parquet")).count()
            }
        }
    }

    fn run(&self, sql: &str) -> exn::Result<Vec<Vec<Value>>, ControlError> {
        self.control
            .execute_sql(sql, Some(1000))
            .map(|out| out.rows)
    }

    #[track_caller]
    fn ok(&self, sql: &str) -> Vec<Vec<Value>> {
        self.run(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
    }

    #[track_caller]
    fn status(&self, sql: &str) -> String {
        self.ok(sql)[0][0].as_str().unwrap().to_owned()
    }

    #[track_caller]
    fn fails(&self, sql: &str, expected: &str) {
        match self.run(sql) {
            Ok(rows) => panic!("{sql} returned {rows:?}"),
            Err(error) => assert!(error.message.contains(expected), "{sql}: {error:?}"),
        }
    }

    /// Column names and types, in order.
    #[track_caller]
    fn columns(&self, table: &str) -> Vec<(String, String)> {
        let text = |value: &Value| value.as_str().unwrap().to_ascii_lowercase();
        self.ok(&format!("DESCRIBE {table}"))
            .iter()
            .map(|row| (row[0].as_str().unwrap().to_owned(), text(&row[1])))
            .collect()
    }

    /// A second engine on the same catalog, with its own caches.
    fn rival(&self) -> ControlPlane {
        control(&self.workspace)
    }
}

/// Runs one check against every kind of catalog at the same time.
async fn in_every_catalog(check: fn(&Lake)) {
    let lakes = [
        ("directory", Lake::directory()),
        ("s3", Lake::s3().await),
        ("rest", Lake::rest(false, None).await),
    ];
    let checks = lakes.map(|(name, lake)| {
        let check = tokio::task::spawn_blocking(move || check(&lake));
        (name, check)
    });
    for (name, check) in checks {
        if let Err(error) = check.await {
            panic!("{name} catalog: {error}");
        }
    }
}

/// Runs blocking SQL beside the servers of the test.
async fn blocking(test: impl FnOnce() + Send + 'static) {
    tokio::task::spawn_blocking(test).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reused_rest_reader_follows_external_commits_and_reused_column_names() {
    let lake = Lake::rest(true, None).await;
    blocking(move || {
        let writer = lake.rival();
        let write = |sql| writer.execute_sql(sql, None).unwrap();
        write("CREATE TABLE lake.s.t (x INT)");
        write("INSERT INTO lake.s.t VALUES (10), (20)");
        let sql = "SELECT count(*) FROM lake.s.t WHERE x = 10";
        assert_eq!(lake.ok(sql), [[json!(1)]]);
        write("ALTER TABLE lake.s.t RENAME COLUMN x TO old_x");
        write("ALTER TABLE lake.s.t ADD x INT");
        assert_eq!(lake.ok(sql), [[json!(0)]]);
        write("INSERT INTO lake.s.t VALUES (30, 10), (10, 20)");
        for (filter, expected) in [
            ("x = 10", vec![30]),
            ("x IS NULL", vec![10, 20]),
            ("old_x = 10", vec![10, 10]),
        ] {
            let rows = lake.ok(&format!(
                "SELECT old_x FROM lake.s.t WHERE {filter} ORDER BY old_x"
            ));
            assert_eq!(
                rows,
                expected
                    .into_iter()
                    .map(|v| vec![json!(v)])
                    .collect::<Vec<_>>()
            );
        }
    })
    .await;
}

fn check_evolution(lake: &Lake) {
    lake.ok(
        "CREATE TABLE lake.s.t (id INT NOT NULL, price REAL, note VARCHAR, amount DECIMAL(9, 2))",
    );
    lake.ok("INSERT INTO lake.s.t VALUES (1, 1.5, 'a', 1.25), (2, 2.5, 'b', 2.50)");
    // Files written before a change read under the new columns.
    let altered = "Altered table 'lake.s.t'";
    for sql in [
        "ALTER TABLE lake.s.t ADD COLUMN region VARCHAR COMMENT 'sales region'",
        "ALTER TABLE lake.s.t ADD COLUMN IF NOT EXISTS seen TIMESTAMPTZ",
        "ALTER TABLE lake.s.t ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE lake.s.t ALTER COLUMN price SET DATA TYPE DOUBLE",
        "ALTER TABLE lake.s.t ALTER COLUMN amount TYPE DECIMAL(18, 2)",
        "ALTER TABLE lake.s.t ALTER COLUMN id DROP NOT NULL",
        "ALTER TABLE lake.s.t ALTER COLUMN id COMMENT 'order'",
        "ALTER TABLE lake.s.t ALTER COLUMN id SET COMMENT 'order id'",
        "ALTER TABLE lake.s.t RENAME COLUMN note TO \"Label\"",
    ] {
        assert_eq!(lake.status(sql), altered, "{sql}");
    }
    let unchanged = "Table 'lake.s.t' is unchanged";
    for sql in [
        "ALTER TABLE lake.s.t ADD COLUMN IF NOT EXISTS Region INT",
        "ALTER TABLE lake.s.t DROP COLUMN IF EXISTS missing",
        "ALTER TABLE lake.s.t ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE lake.s.t ALTER COLUMN id DROP NOT NULL",
        "ALTER TABLE lake.s.t ALTER COLUMN id COMMENT 'order id'",
        "ALTER TABLE lake.s.t UNSET PROPERTIES IF EXISTS ('missing')",
    ] {
        assert_eq!(lake.status(sql), unchanged, "{sql}");
    }
    lake.ok("INSERT INTO lake.s.t VALUES (3000000000, 3.5, 'c', 9999999999.99, 'eu', TIMESTAMPTZ '2024-01-01 00:00:00Z')");
    lake.ok("INSERT INTO lake.s.t VALUES (NULL, NULL, NULL, NULL, NULL, NULL)");
    let all = "SELECT id, price, \"Label\", amount, region FROM lake.s.t ORDER BY id NULLS LAST";
    let expected = lake.ok(all);
    assert_eq!(expected.len(), 4);
    assert_eq!(expected[0][..3], [json!(1), json!(1.5), json!("a")]);
    assert_eq!(expected[0][4], Value::Null);
    assert_eq!(expected[2][0], json!(3_000_000_000_i64));
    assert_eq!(expected[2][4], json!("eu"));
    assert_eq!(
        lake.rival().execute_sql(all, Some(10)).unwrap().rows,
        expected
    );
    // Pruning compares the bounds of narrower files with the promoted type.
    for (filter, count) in [
        ("id = 2", 1),
        ("id > 2147483647", 1),
        ("price < 2.0", 1),
        ("amount >= 2.5", 2),
        ("region IS NULL", 3),
        ("region = 'eu'", 1),
    ] {
        let sql = format!("SELECT count(*) FROM lake.s.t WHERE {filter}");
        assert_eq!(lake.ok(&sql), [[json!(count)]], "{filter}");
    }

    // A dropped name can return, without the values of the dropped column.
    lake.ok("ALTER TABLE lake.s.t DROP COLUMN region");
    lake.ok("ALTER TABLE lake.s.t ADD region VARCHAR");
    assert_eq!(
        lake.ok("SELECT count(*) FROM lake.s.t WHERE region IS NULL"),
        [[json!(4)]]
    );
    let names: Vec<_> = lake.columns("lake.s.t");
    let names: Vec<_> = names.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["id", "price", "Label", "amount", "seen", "region"]);
    lake.ok("OPTIMIZE lake.s.t");
    assert_eq!(
        lake.ok("SELECT count(*), max(id) FROM lake.s.t"),
        [[json!(4), json!(3_000_000_000_i64)]]
    );

    // Column settings follow a rename, and unusable settings are refused.
    lake.ok("ALTER TABLE lake.s.t SET PROPERTIES ('owner'='ops', 'goose.write.column.id.encoding'='delta')");
    lake.ok("ALTER TABLE lake.s.t RENAME COLUMN id TO key");
    lake.ok("ALTER TABLE lake.s.t UNSET PROPERTIES ('owner')");
    lake.fails(
        "ALTER TABLE lake.s.t UNSET PROPERTIES ('owner')",
        "does not exist",
    );
    lake.ok("INSERT INTO lake.s.t VALUES (7, NULL, NULL, NULL, NULL, NULL)");
    if lake.is_rest() {
        let (_, metadata) = lake.catalog().table("s", "t").unwrap();
        let properties = &metadata["properties"];
        assert_eq!(properties["goose.write.column.key.encoding"], "delta");
        assert_eq!(properties["goose.write.column.id.encoding"], Value::Null);
        assert_eq!(properties["owner"], Value::Null);
        let schemas = metadata["schemas"].as_array().unwrap();
        let current = schemas
            .iter()
            .find(|schema| schema["schema-id"] == metadata["current-schema-id"])
            .unwrap();
        let fields = &current["fields"];
        assert_eq!(
            fields[0],
            json!({
                "id": 1, "name": "key", "required": false, "type": "long", "doc": "order id",
            })
        );
        assert_eq!(fields[5]["id"], 7, "a dropped field ID is not reused");
    }
}

fn check_refusals(lake: &Lake) {
    lake.ok(
        "CREATE TABLE lake.s.r (id INT, day DATE, name VARCHAR, big BIGINT) PARTITION BY (day)",
    );
    lake.ok("INSERT INTO lake.s.r VALUES (1, DATE '2024-01-01', 'a', 1)");
    lake.ok("CREATE TABLE lake.s.other (id INT)");
    let before = lake.columns("lake.s.r");
    for (action, expected) in [
        ("ADD COLUMN id INT", "already exists"),
        ("ADD COLUMN x INT NOT NULL", "cannot be NOT NULL"),
        ("ADD COLUMN x SMALLINT", "do not support"),
        ("DROP COLUMN day", "partition field 'day' uses it"),
        ("DROP COLUMN missing", "not found"),
        ("RENAME COLUMN missing TO x", "not found"),
        ("RENAME COLUMN id TO name", "already exists"),
        ("ALTER COLUMN big TYPE INT", "Cannot change the type"),
        ("ALTER COLUMN id TYPE DOUBLE", "Cannot change the type"),
        ("ALTER COLUMN name TYPE INT", "Cannot change the type"),
        (
            "ALTER COLUMN id SET NOT NULL",
            "SET NOT NULL is not supported",
        ),
        ("SET PROPERTIES ('format-version'='3')", "is reserved"),
        (
            "SET PROPERTIES ('write.format.default'='orc')",
            "Unsupported Iceberg data file format",
        ),
        ("SET PROPERTIES ('goose.write.profile'='none')", ""),
        ("ADD PARTITION FIELD day", "already exists"),
        ("ADD PARTITION FIELD day AS other", "already applies"),
        ("ADD PARTITION FIELD hour(day)", "does not support"),
        ("ADD PARTITION FIELD bucket(4, id) AS name", "conflicts"),
        ("DROP PARTITION FIELD missing", "not found"),
        ("RENAME TO other", "already exists"),
        ("RENAME TO missing.x", ""),
        (
            "RENAME TO elsewhere.s.x",
            "cannot move a table out of catalog",
        ),
    ] {
        lake.fails(&format!("ALTER TABLE lake.s.r {action}"), expected);
    }
    lake.fails("ALTER TABLE lake.s.missing ADD COLUMN x INT", "not found");
    lake.fails("ALTER TABLE lake.s.other DROP COLUMN id", "only column");
    assert_eq!(lake.columns("lake.s.r"), before);
    assert_eq!(lake.ok("SELECT id FROM lake.s.r"), [[json!(1)]]);
}

fn check_partition_evolution(lake: &Lake) {
    lake.ok(
        "CREATE TABLE lake.s.p (id INT, ts TIMESTAMP, region VARCHAR) PARTITION BY (month(ts))",
    );
    let insert = |from: i32| {
        lake.ok(&format!(
            "INSERT INTO lake.s.p VALUES ({from}, TIMESTAMP '2024-01-31 23:59:59', 'eu'), \
             ({}, TIMESTAMP '2024-02-01 00:00:00', 'us')",
            from + 1
        ));
    };
    insert(1);
    for action in [
        "ADD PARTITION FIELD day(ts)",
        "ADD PARTITION FIELD region AS area",
        "DROP PARTITION FIELD ts_month",
        "ADD PARTITION FIELD bucket(4, id)",
    ] {
        lake.ok(&format!("ALTER TABLE lake.s.p {action}"));
        insert(
            lake.ok("SELECT max(id) + 1 FROM lake.s.p")[0][0]
                .as_i64()
                .unwrap() as i32,
        );
    }
    // A column that only earlier specs use can go. Their manifests stay readable.
    lake.ok("ALTER TABLE lake.s.p DROP PARTITION FIELD area");
    lake.ok("ALTER TABLE lake.s.p DROP COLUMN region");
    lake.ok("ALTER TABLE lake.s.p RENAME COLUMN ts TO at");
    lake.ok("INSERT INTO lake.s.p VALUES (11, TIMESTAMP '2024-03-01 12:00:00')");
    let ids: Vec<_> = (1..=11).map(|id| vec![json!(id)]).collect();
    assert_eq!(lake.ok("SELECT id FROM lake.s.p ORDER BY id"), ids);
    assert_eq!(
        lake.ok("SELECT count(*) FROM lake.s.p WHERE at < TIMESTAMP '2024-02-01 00:00:00'"),
        [[json!(5)]]
    );
    lake.ok("OPTIMIZE lake.s.p");
    assert_eq!(lake.ok("SELECT id FROM lake.s.p ORDER BY id"), ids);
    if lake.is_rest() {
        let (_, metadata) = lake.catalog().table("s", "p").unwrap();
        let ids: Vec<_> = metadata["partition-specs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|spec| {
                let fields = spec["fields"].as_array().unwrap().iter();
                (
                    spec["spec-id"].as_i64().unwrap(),
                    fields.map(|f| f["field-id"].as_i64().unwrap()).collect(),
                )
            })
            .collect();
        let expected: Vec<(i64, Vec<i64>)> = vec![
            (0, vec![1000]),
            (1, vec![1000, 1001]),
            (2, vec![1000, 1001, 1002]),
            (3, vec![1001, 1002]),
            (4, vec![1001, 1002, 1003]),
            (5, vec![1001, 1003]),
        ];
        assert_eq!(ids, expected);
        assert_eq!(metadata["last-partition-id"], 1003);
    }
}

fn check_rename(lake: &Lake) {
    lake.ok("CREATE TABLE lake.s.old AS SELECT 1 AS id");
    lake.ok("CREATE SCHEMA lake.archive");
    assert_eq!(
        lake.status("ALTER TABLE lake.s.old RENAME TO new"),
        "Renamed table 'lake.s.old' to 'lake.s.new'"
    );
    lake.fails("SELECT * FROM lake.s.old", "not found");
    lake.ok("INSERT INTO lake.s.new VALUES (2)");

    // The renamed table keeps its files, so a new table under the old name needs others.
    lake.ok("CREATE TABLE lake.s.old AS SELECT 10 AS id");
    lake.ok("DROP TABLE lake.s.old PURGE");
    lake.ok("CREATE OR REPLACE TABLE lake.s.old (id INT)");
    lake.ok("INSERT INTO lake.s.old VALUES (11)");
    lake.ok("ALTER TABLE lake.s.new RENAME TO lake.archive.moved");
    assert_eq!(
        lake.ok("SELECT id FROM lake.archive.moved ORDER BY id"),
        [[json!(1)], [json!(2)]]
    );
    assert_eq!(lake.ok("SELECT id FROM lake.s.old"), [[json!(11)]]);
}

fn check_schemas(lake: &Lake) {
    assert_eq!(
        lake.status("CREATE SCHEMA lake.a"),
        "Created schema 'lake.a'"
    );
    let error = lake.run("CREATE SCHEMA lake.a").unwrap_err();
    assert_eq!(error.code, ErrorCode::CasConflict);
    assert_eq!(error.message, "Schema 'lake.a' already exists");
    assert_eq!(
        lake.status("CREATE SCHEMA IF NOT EXISTS lake.a"),
        "Schema 'lake.a' already exists; skipped"
    );
    lake.ok("CREATE TABLE lake.a.t AS SELECT 1 AS id");
    lake.ok("CREATE TABLE lake.a.u (id INT)");
    for sql in [
        "DROP SCHEMA lake.a",
        "DROP SCHEMA IF EXISTS lake.a RESTRICT",
    ] {
        lake.fails(sql, "is not empty (2 tables)");
    }
    assert_eq!(lake.ok("SELECT id FROM lake.a.t"), [[json!(1)]]);
    assert_eq!(
        lake.status("DROP SCHEMA lake.a CASCADE"),
        "Dropped schema 'lake.a'"
    );
    lake.fails("SELECT id FROM lake.a.t", "not found");
    lake.fails("DROP SCHEMA lake.a", "Schema 'lake.a' not found");
    assert_eq!(
        lake.status("DROP SCHEMA IF EXISTS lake.a CASCADE"),
        "Schema 'lake.a' does not exist; skipped"
    );
    let schemas = lake.ok("SHOW SCHEMAS FROM lake");
    assert!(!schemas.iter().any(|row| row[1] == "a"), "{schemas:?}");

    // An unqualified schema belongs to the current catalog.
    lake.fails("CREATE SCHEMA b", "needs a catalog");
    lake.fails("CREATE SCHEMA nowhere.b", "is not attached");
    lake.fails("CREATE SCHEMA lake.a.b", "[catalog.]schema");
    lake.ok("USE lake");
    lake.ok("CREATE SCHEMA b");
    lake.ok("DROP SCHEMA b");
}

/// Denies writes to every object named `locked`.
struct Locked;

impl TableAuthorizer for Locked {
    fn authorize(
        &self,
        _: &Principal,
        access: TableAccess,
        resource: &TableResource<'_>,
    ) -> exn::Result<(), ControlError> {
        if access == TableAccess::Write && resource.table_name.ends_with(".locked") {
            exn::bail!(ControlError::access_denied("Locked object"));
        }
        Ok(())
    }
}

fn check_guards(lake: &Lake) {
    // Nothing is dropped while one object of the schema belongs to another writer.
    lake.ok("CREATE TABLE lake.g.mine AS SELECT 1 AS id");
    let squatted = lake
        .run("CREATE TABLE lake.g.owned (id INT) WITH ('goose.managed_by' = 'postberg')")
        .unwrap_err();
    assert_eq!(squatted.code, ErrorCode::AccessDenied, "{squatted:?}");
    let mut managed = goose_session::SessionContext::new();
    managed
        .apply_workspace_text(
            &lake.workspace,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    managed.set_write_origin(goose_ir::WriteOriginWire::Managed("postberg".into()));
    managed
        .execute_etl_sql(
            "CREATE TABLE lake.g.owned (id INT) WITH ('goose.managed_by' = 'postberg')",
        )
        .unwrap();
    for sql in [
        "ALTER TABLE lake.g.owned ADD COLUMN x INT",
        "ALTER TABLE lake.g.owned UNSET PROPERTIES ('goose.managed_by')",
        "ALTER TABLE lake.g.owned RENAME TO taken",
        "ALTER TABLE lake.g.mine SET PROPERTIES ('goose.managed_by'='postberg')",
        "DROP SCHEMA lake.g CASCADE",
    ] {
        let error = lake.run(sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::AccessDenied, "{sql}: {error:?}");
    }
    assert_eq!(lake.ok("SELECT id FROM lake.g.mine"), [[json!(1)]]);

    // A policy on one table also covers statements that reach it indirectly.
    lake.ok("CREATE TABLE lake.h.free AS SELECT 1 AS id");
    lake.ok("CREATE TABLE lake.h.locked AS SELECT 1 AS id");
    let restricted = lake.rival().with_table_authorizer(Arc::new(Locked));
    let read_only = control(&lake.workspace.replace("read_only=false", "read_only=true"));
    for (control, reason, statements) in [
        (
            restricted,
            "Locked object",
            vec![
                "ALTER TABLE lake.h.locked ADD COLUMN x INT",
                "ALTER TABLE lake.h.locked RENAME TO open",
                "ALTER TABLE lake.g.mine RENAME TO locked",
                "ALTER TABLE lake.g.mine RENAME TO h.locked",
                "DROP SCHEMA lake.h CASCADE",
                "CREATE SCHEMA lake.locked",
                "DROP SCHEMA lake.locked",
            ],
        ),
        (
            read_only,
            "read-only",
            vec![
                "ALTER TABLE lake.h.free ADD COLUMN x INT",
                "ALTER TABLE lake.h.free RENAME TO other",
                "CREATE SCHEMA lake.other",
                "DROP SCHEMA lake.h CASCADE",
            ],
        ),
    ] {
        for sql in statements {
            let error = control.execute_sql(sql, None).unwrap_err();
            assert_eq!(error.code, ErrorCode::AccessDenied, "{sql}: {error:?}");
            assert!(error.message.contains(reason), "{sql}: {error:?}");
        }
    }
    assert_eq!(lake.columns("lake.h.free").len(), 1);

    if !lake.is_rest() {
        lake.ok("CREATE VIEW lake.h.v AS SELECT id FROM lake.h.free");
        lake.fails("ALTER TABLE lake.h.v ADD COLUMN x INT", "is a view");
        lake.fails("ALTER TABLE lake.h.free RENAME TO v", "already exists");
        lake.fails("DROP SCHEMA lake.h", "(2 tables, 1 view)");
    }
    lake.ok("DROP SCHEMA lake.h CASCADE");
    lake.ok("CREATE SCHEMA lake.h");
    lake.ok("DROP SCHEMA lake.h RESTRICT");
}

/// Every way to create a table again after it was dropped.
fn check_recreation(lake: &Lake) {
    let empty = |id: i32| {
        (
            "(id INT)".to_owned(),
            format!("INSERT INTO $t VALUES ({id})"),
        )
    };
    let query = |id: i32| (format!("AS SELECT {id} AS id"), String::new());
    let mut index = 0;
    for purge in ["", " PURGE"] {
        for first in [empty(1), query(1)] {
            for (create, second) in [
                ("CREATE OR REPLACE", empty(2)),
                ("CREATE OR REPLACE", query(2)),
                ("CREATE", query(2)),
            ] {
                let table = format!("lake.re.t{index}");
                index += 1;
                let run = |sql: &str| {
                    if !sql.is_empty() {
                        lake.ok(&sql.replace("$t", &table));
                    }
                };
                run(&format!("CREATE TABLE $t {}", first.0));
                run(&first.1);
                run(&format!("DROP TABLE $t{purge}"));
                run(&format!("{create} TABLE $t {}", second.0));
                run(&second.1);
                let rows = lake.ok(&format!("SELECT id FROM {table}"));
                assert_eq!(
                    rows,
                    [[json!(2)]],
                    "{create} {second:?} after{purge} {first:?}"
                );
            }
        }
    }
    lake.ok("CREATE OR REPLACE TABLE lake.re.t0 AS SELECT 3 AS id");
    assert_eq!(lake.ok("SELECT id FROM lake.re.t0"), [[json!(3)]]);
}

fn check_day_partitions(lake: &Lake) {
    for (name, ty, literal) in [
        ("by_ts", "TIMESTAMP", "TIMESTAMP '$d 23:59:59.999999'"),
        ("by_tz", "TIMESTAMPTZ", "TIMESTAMPTZ '$d 00:00:00Z'"),
        ("by_date", "DATE", "DATE '$d'"),
    ] {
        let table = format!("lake.days.{name}");
        lake.ok(&format!(
            "CREATE TABLE {table} (id INT, at {ty}) PARTITION BY (day(at))"
        ));
        // Days before the epoch have negative partition values.
        let days = ["1969-12-31", "1970-01-01", "2024-02-28", "2024-02-29"];
        let value = |day: &str| literal.replace("$d", day);
        let rows: Vec<_> = (1..)
            .zip(days)
            .map(|(id, day)| format!("({id}, {})", value(day)))
            .collect();
        lake.ok(&format!("INSERT INTO {table} VALUES {}", rows.join(", ")));
        lake.ok(&format!(
            "INSERT INTO {table} VALUES (5, NULL), (6, {})",
            value("2024-03-01")
        ));
        let ids = |filter: &str| -> Vec<i64> {
            lake.ok(&format!("SELECT id FROM {table} {filter} ORDER BY id"))
                .iter()
                .map(|row| row[0].as_i64().unwrap())
                .collect()
        };
        assert_eq!(ids(""), [1, 2, 3, 4, 5, 6]);
        assert_eq!(ids("WHERE at IS NULL"), [5]);
        for (index, day) in days.iter().enumerate() {
            let filter = format!("WHERE at = {}", value(day));
            assert_eq!(ids(&filter), [index as i64 + 1], "{filter}");
            let sql = format!("SELECT id FROM {table} {filter}");
            let pruned = lake.control.execute_sql(&sql, None).unwrap().pruned_files;
            assert_eq!(pruned, 5, "{filter}");
        }
        assert_eq!(ids(&format!("WHERE at < {}", value("1970-01-01"))), [1]);
        lake.ok(&format!(
            "CREATE TABLE {table}_copy PARTITION BY (day(at)) AS SELECT * FROM {table}"
        ));
        lake.ok(&format!("OPTIMIZE {table}"));
        assert_eq!(ids(""), [1, 2, 3, 4, 5, 6]);
        assert_eq!(
            lake.ok(&format!("SELECT count(*) FROM {table}_copy")),
            [[json!(6)]]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columns_and_properties_evolve() {
    in_every_catalog(check_evolution).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsafe_alterations_leave_the_table_unchanged() {
    in_every_catalog(check_refusals).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_fields_evolve() {
    in_every_catalog(check_partition_evolution).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemas_are_created_and_dropped() {
    in_every_catalog(check_schemas).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owners_policies_and_read_only_mounts_guard_every_change() {
    in_every_catalog(check_guards).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renamed_tables_keep_their_data() {
    in_every_catalog(check_rename).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropped_tables_can_be_created_or_replaced() {
    in_every_catalog(check_recreation).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn day_partitions_write_prune_and_read() {
    in_every_catalog(check_day_partitions).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alterations_rebase_onto_concurrent_commits() {
    let lake = Lake::rest(false, None).await;
    blocking(move || {
        lake.ok("CREATE TABLE lake.s.t (id INT)");
        let race = |sql: &'static str| {
            let rival = lake.rival();
            CommitFault::Race(Box::new(move || {
                rival.execute_sql(sql, None).unwrap();
            }))
        };
        lake.catalog().inject([
            race("INSERT INTO lake.s.t VALUES (1)"),
            CommitFault::Reject(409),
        ]);
        lake.ok("ALTER TABLE lake.s.t ADD COLUMN a INT");
        lake.catalog()
            .inject([race("ALTER TABLE lake.s.t ADD COLUMN b INT")]);
        lake.ok("ALTER TABLE lake.s.t ADD COLUMN c INT");
        assert_eq!(
            lake.ok("SELECT id, a, b, c FROM lake.s.t"),
            [[json!(1), Value::Null, Value::Null, Value::Null]]
        );
        let (_, metadata) = lake.catalog().table("s", "t").unwrap();
        assert_eq!(metadata["last-column-id"], 4);

        // A change that no longer applies to the newer table fails, as does one that never gets
        // through.
        lake.catalog()
            .inject([race("ALTER TABLE lake.s.t DROP COLUMN a")]);
        lake.fails("ALTER TABLE lake.s.t RENAME COLUMN a TO z", "not found");
        let (location, _) = lake.catalog().table("s", "t").unwrap();
        lake.catalog()
            .inject(std::iter::repeat_with(|| CommitFault::Reject(409)).take(9));
        let error = lake
            .run("ALTER TABLE lake.s.t ADD COLUMN d INT")
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::CasConflict);
        lake.catalog().take_commits();
        assert_eq!(lake.catalog().table("s", "t").unwrap().0, location);
    })
    .await;

    let lake = Lake::directory();
    blocking(move || {
        lake.ok("CREATE TABLE lake.s.t (id INT)");
        let writers: Vec<_> = (0..4)
            .map(|index| {
                let rival = lake.rival();
                std::thread::spawn(move || {
                    let sql = format!("ALTER TABLE lake.s.t ADD COLUMN c{index} INT");
                    rival.execute_sql(&sql, None).map(drop)
                })
            })
            .collect();
        let added = writers
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .filter(|result| match result {
                Ok(()) => true,
                Err(error) => {
                    assert_eq!(error.code, ErrorCode::CasConflict);
                    false
                }
            })
            .count();
        assert!(added > 0);
        assert_eq!(lake.columns("lake.s.t").len(), 1 + added);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn statements_of_one_job_see_earlier_alterations() {
    let lake = Lake::directory();
    let server = common::TestHttpServer::start(lake.control.clone()).await;
    let url = format!("{}/api/v1/jobs", server.url());
    let headers = [("Content-Type", "application/json")];

    // Multi-mutation scripts are rejected by the Single-DML Script Guard.
    let multi_sql = "CREATE SCHEMA lake.s; CREATE TABLE lake.s.t (id INT)";
    let multi_body = json!({"sql": multi_sql, "wait_ms": 30_000}).to_string();
    let rejected = goose_control::http_request("POST", &url, Some(multi_body.as_bytes()), &headers)
        .await
        .unwrap();
    assert_eq!(rejected.status, 400);
    let err: Value = serde_json::from_slice(&rejected.body).unwrap();
    assert_eq!(err["error"]["code"], "invalid_sql", "{err}");

    // Sequential single-mutation jobs observe every prior schema & table alteration.
    for step in [
        "CREATE SCHEMA lake.s",
        "CREATE TABLE lake.s.t (id INT)",
        "ALTER TABLE lake.s.t ADD COLUMN note VARCHAR",
        "ALTER TABLE lake.s.t RENAME COLUMN id TO key",
        "ALTER TABLE lake.s.t ALTER COLUMN key TYPE BIGINT",
        "INSERT INTO lake.s.t (key, note) VALUES (3000000000, 'x')",
        "ALTER TABLE lake.s.t RENAME TO u",
        "INSERT INTO lake.s.u SELECT key + 1, note FROM lake.s.u",
        "CREATE TABLE lake.s.t (label VARCHAR)",
        "INSERT INTO lake.s.t VALUES ('recreated')",
    ] {
        let body = json!({"sql": step, "wait_ms": 30_000}).to_string();
        let reply = goose_control::http_request("POST", &url, Some(body.as_bytes()), &headers)
            .await
            .unwrap();
        let job: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(job["state"], "SUCCEEDED", "{step}: {job}");
    }
    server.stop().await;
    blocking(move || {
        assert_eq!(
            lake.ok("SELECT key FROM lake.s.u ORDER BY key"),
            [[json!(3_000_000_000_i64)], [json!(3_000_000_001_i64)]]
        );
        assert_eq!(
            lake.ok("SELECT label FROM lake.s.t"),
            [[json!("recreated")]]
        );
    })
    .await;
}

/// Tables outside any catalog change through the metadata in their own directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tables_with_explicit_locations_evolve() {
    let dir = TestDir::new("iceberg-ddl-standalone");
    let local = dir.path().join("t").display().to_string();
    for (lake, location) in [
        (Lake::directory(), local),
        (Lake::s3().await, "s3://b/standalone/t".to_owned()),
    ] {
        blocking(move || {
            lake.ok(&format!(
                "CREATE TABLE t (id INT) USING ICEBERG LOCATION '{location}'"
            ));
            lake.ok("INSERT INTO t VALUES (1)");
            lake.ok("ALTER TABLE t ADD COLUMN day DATE");
            lake.ok("ALTER TABLE t ADD PARTITION FIELD day(day) AS day_part");
            lake.ok("INSERT INTO t VALUES (2, DATE '2024-01-01'), (3, DATE '2024-01-02')");
            assert_eq!(
                lake.ok("SELECT id FROM t WHERE day = DATE '2024-01-02'"),
                [[json!(3)]]
            );
            lake.fails("ALTER TABLE t RENAME TO u", "attached Iceberg catalog");
            lake.ok("DROP TABLE t");
            lake.ok(&format!(
                "CREATE OR REPLACE TABLE t USING ICEBERG LOCATION '{location}' AS SELECT 9 AS id"
            ));
            assert_eq!(lake.ok("SELECT * FROM t"), [[json!(9)]]);
        })
        .await;
    }
    let unrelated = dir.path().join("user_data");
    std::fs::create_dir_all(&unrelated).unwrap();
    std::fs::write(unrelated.join("notes.txt"), b"keep me").unwrap();
    let lake = Lake::directory();
    let unrelated_path = unrelated.display().to_string();
    blocking(move || {
        lake.fails(
            &format!(
                "CREATE OR REPLACE TABLE guarded USING ICEBERG LOCATION '{unrelated_path}' AS SELECT 1 AS id"
            ),
            "unrelated entries",
        );
        assert_eq!(
            std::fs::read(std::path::Path::new(&unrelated_path).join("notes.txt")).unwrap(),
            b"keep me"
        );
    })
    .await;
}

fn creations(changes: Vec<(String, Value)>) -> Vec<(String, Value)> {
    let creates =
        |(target, _): &(String, Value)| target.starts_with("POST") && target.ends_with("/tables");
    changes.into_iter().filter(creates).collect()
}

/// Without a known storage owner, planning first tries to stage a table (`stages`).
fn check_owned_storage(lake: &Lake, stages: bool) {
    let catalog = lake.catalog();
    lake.ok("CREATE TABLE lake.s.t (id INT, ts TIMESTAMP) PARTITION BY (day(ts))");
    let created = creations(catalog.take_changes());
    // The first attempt finds no schema.
    assert_eq!(created.len(), 2);
    for (_, request) in &created {
        assert_eq!(request["stage-create"], false);
        assert!(request.get("location").is_none(), "{request}");
        assert_eq!(request["partition-spec"]["fields"][0]["transform"], "day");
    }
    lake.ok("INSERT INTO lake.s.t VALUES (1, TIMESTAMP '2024-01-01 00:00:00')");
    lake.ok("ALTER TABLE lake.s.t ADD COLUMN note VARCHAR");
    catalog.take_changes();

    // A query fills the table that a plain creation made.
    for create in ["CREATE", "CREATE OR REPLACE"] {
        lake.ok(&format!(
            "{create} TABLE lake.s.copy PARTITION BY (day(ts)) AS SELECT id, ts FROM lake.s.t"
        ));
        let changes = catalog.take_changes();
        let commits = changes
            .iter()
            .filter(|(target, _)| target.ends_with("/tables/copy"))
            .count();
        assert_eq!(commits, 1, "{changes:?}");
        let mut created = creations(changes);
        let (_, creation) = created.pop().unwrap();
        assert_eq!(creation["stage-create"], false);
        assert!(creation.get("location").is_none());
        assert_eq!(!created.is_empty(), stages, "{created:?}");
        for (_, refused) in created {
            assert_eq!(refused["stage-create"], true);
        }
        assert_eq!(lake.ok("SELECT id FROM lake.s.copy"), [[json!(1)]]);
        let (_, metadata) = catalog.table("s", "copy").unwrap();
        assert_eq!(metadata["snapshots"].as_array().unwrap().len(), 1);
        lake.ok("CREATE OR REPLACE TABLE lake.s.copy AS SELECT 2 AS id");
        assert_eq!(lake.ok("SELECT id FROM lake.s.copy"), [[json!(2)]]);
        lake.fails(
            "CREATE TABLE lake.s.copy AS SELECT 1 AS id",
            "already exists",
        );
        let refusal = if stages {
            "must be purged"
        } else {
            "use DROP TABLE ... PURGE"
        };
        lake.fails("DROP TABLE lake.s.copy", refusal);
        lake.ok("DROP TABLE lake.s.copy PURGE");
        let changes = catalog.take_changes();
        let (dropped, _) = changes.last().unwrap();
        assert_eq!(
            dropped,
            "DELETE namespaces/s/tables/copy?purgeRequested=true"
        );
    }

    // A replacement between POST and the first load must never receive the CTAS rows.
    let rival = lake.rival();
    catalog.after_create(move || {
        rival
            .execute_sql("DROP TABLE lake.s.raced PURGE", None)
            .unwrap();
        rival
            .execute_sql("CREATE TABLE lake.s.raced (id BIGINT)", None)
            .unwrap();
    });
    lake.fails("CREATE TABLE lake.s.raced AS SELECT 1 AS id", "");
    assert!(lake.ok("SELECT id FROM lake.s.raced").is_empty());

    // A failed CTAS cannot safely remove its empty table by name.
    catalog.take_changes();
    let files = lake.data_files();
    lake.fails(
        "CREATE TABLE lake.s.bad AS SELECT CAST(note AS INT) AS n FROM (VALUES ('x')) v(note)",
        "",
    );
    catalog.inject([CommitFault::Reject(403)]);
    lake.fails(
        "CREATE TABLE lake.s.rejected AS SELECT 1 AS id",
        "may remain",
    );
    assert!(
        catalog.table("s", "rejected").unwrap().1["snapshots"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        catalog
            .take_changes()
            .iter()
            .all(|(target, _)| !target.starts_with("DELETE"))
    );
    assert_eq!(lake.data_files(), files);
    // A commit whose response was lost did fill the table.
    catalog.inject([CommitFault::LoseResponse]);
    lake.ok("CREATE TABLE lake.s.lost AS SELECT 1 AS id");
    assert_eq!(lake.ok("SELECT id FROM lake.s.lost"), [[json!(1)]]);

    // Planning creates nothing.
    catalog.take_changes();
    lake.ok("EXPLAIN CREATE TABLE lake.s.planned AS SELECT 1 AS id");
    for (_, request) in creations(catalog.take_changes()) {
        assert_eq!(request["stage-create"], true);
    }
    assert!(catalog.table("s", "planned").is_none());
    lake.ok("EXPLAIN ANALYZE CREATE TABLE lake.s.planned AS SELECT 1 AS id");
    assert_eq!(lake.ok("SELECT id FROM lake.s.planned"), [[json!(1)]]);

    // The embedded session takes the same path as the coordinator.
    let mut session = goose_session::SessionContext::new();
    session
        .apply_workspace_text(
            &lake.workspace,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    session
        .execute_etl_sql("CREATE TABLE lake.s.embedded AS SELECT 7 AS id")
        .unwrap();
    assert_eq!(lake.ok("SELECT id FROM lake.s.embedded"), [[json!(7)]]);
    catalog.take_changes();
    session
        .execute_etl_sql(
            "CREATE TABLE lake.s.invalid AS SELECT CAST(note AS INT) AS n FROM (VALUES ('x')) v(note)",
        )
        .unwrap_err();
    assert!(
        catalog
            .take_changes()
            .iter()
            .all(|(target, _)| !target.starts_with("DELETE"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalogs_that_own_table_storage_create_tables_without_staging() {
    // The refusal of a staged creation reveals such a catalog.
    let lake = Lake::rest(true, None).await;
    blocking(move || check_owned_storage(&lake, true)).await;

    // The signing service names it in advance.
    let signer = SigV4Verifier {
        access_key_id: "signer-ak".into(),
        secret_access_key: "signer-sk".into(),
        session_token: None,
        region: "eu-west-1".into(),
        service: "s3tables".into(),
    };
    let lake = Lake::rest(true, Some(signer)).await;
    blocking(move || {
        check_owned_storage(&lake, false);
        lake.fails(
            "CREATE TABLE lake.s.placed (id INT) LOCATION 's3://bucket/placed'",
            "remove LOCATION",
        );
        lake.ok("DROP SCHEMA lake.s CASCADE");
        assert!(lake.catalog().namespaces().is_empty());
        assert_eq!(lake.data_files(), 0);
    })
    .await;
}
