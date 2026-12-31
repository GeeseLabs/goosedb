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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_ir::ErrorCode;
use serde_json::json;

use crate::common;
use crate::common::test_dir::TestDir;

fn control() -> ControlPlane {
    ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    })
}

#[test]
fn coordinator_purges_owned_datasets_and_preserves_unrelated_files() {
    let root = TestDir::new("coordinator-purge");
    let control = control();
    let (table, format) = ("pq", "PARQUET");
    let location = root.join(table);
    control
        .execute_sql(
            &format!(
                "CREATE TABLE {table} USING {format} LOCATION '{}' AS SELECT 1 AS id",
                location.display()
            ),
            None,
        )
        .unwrap();
    assert!(location.is_dir());
    let marker = location.join("_fixture_marker");
    std::fs::write(&marker, "keep").unwrap();
    let purge = format!("DROP TABLE {table} PURGE");
    let error = control.execute_sql(&purge, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "keep");
    assert_eq!(
        control
            .execute_sql("SELECT id FROM pq", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(1)]]
    );
    std::fs::remove_file(marker).unwrap();
    control.execute_sql(&purge, None).unwrap();
    assert!(!location.exists());
    assert!(control.catalog.get_table(table).is_none());

    let files = [root.join("first.parquet"), root.join("second.parquet")];
    for file in &files {
        control
            .execute_sql(
                &format!("COPY (SELECT 1 AS id) TO '{}'", file.display()),
                None,
            )
            .unwrap();
    }
    let unrelated = root.join("keep.txt");
    std::fs::write(&unrelated, "keep").unwrap();
    control
        .catalog
        .register_parquet("explicit_files", files.to_vec())
        .unwrap();
    let error = control
        .execute_sql("INSERT OVERWRITE explicit_files VALUES (7)", None)
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert!(error.message.contains("writable sink target"), "{error}");
    control
        .execute_sql("DROP TABLE explicit_files PURGE", None)
        .unwrap();
    assert!(files.iter().all(|file| !file.exists()));
    assert!(unrelated.is_file());
}

#[test]
fn directory_mount_can_append_purge_and_detach_cached_tables() {
    let root = TestDir::new("directory-lifecycle");
    let mount = root.join("dir");
    let sibling = root.join("dir2");
    std::fs::create_dir_all(&mount).unwrap();
    std::fs::create_dir_all(&sibling).unwrap();

    let writer = control();
    let tables = [("ice", "ICEBERG", "ice"), ("pq", "PARQUET", "pq")];
    for (table, format, child) in tables {
        writer
            .execute_sql(
                &format!(
                    "CREATE TABLE {table} USING {format} LOCATION '{}' AS SELECT 1 AS id",
                    mount.join(child).display(),
                ),
                None,
            )
            .unwrap();
    }

    let session = control();
    crate::common::edit_workspace(
        &session,
        &format!(
            r#"[catalogs.main]
type="directory"
uri='{}'
read_only=false"#,
            mount.display()
        ),
    );
    crate::common::edit_workspace(&session, "[defaults]\ncatalog='main'");
    writer
        .execute_sql(
            &format!(
                "COPY (SELECT 1 AS id) TO '{}'",
                mount.join("flat.parquet").display()
            ),
            None,
        )
        .unwrap();
    session.execute_sql("DROP TABLE flat PURGE", None).unwrap();
    assert!(!mount.join("flat.parquet").exists());
    for (table, _, child) in tables {
        session
            .execute_sql(&format!("INSERT INTO {table} VALUES (2)"), None)
            .unwrap();
        let rows = session
            .execute_sql(&format!("SELECT id FROM {table} ORDER BY id"), Some(10))
            .unwrap();
        assert_eq!(rows.rows, vec![vec![json!(1)], vec![json!(2)]], "{table}");
        assert!(session.catalog.get_table(table).is_some());

        let error = session
            .execute_sql(&format!("DROP TABLE {table}"), None)
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql);
        assert!(error.message.contains("DROP TABLE ... PURGE or unmount"));
        assert!(mount.join(child).exists());

        session
            .execute_sql(&format!("DROP TABLE main.{table} PURGE"), None)
            .unwrap();
        assert!(!mount.join(child).exists());
        assert!(session.catalog.get_table(table).is_none());
    }
    session
        .execute_sql("DROP TABLE IF EXISTS missing PURGE", None)
        .unwrap();

    session
        .execute_sql("CREATE TABLE cached AS SELECT 1 AS id", None)
        .unwrap();
    session
        .execute_sql(
            &format!(
                "CREATE TABLE unaffected USING PARQUET LOCATION '{}' AS SELECT 42 AS id",
                sibling.join("keep").display(),
            ),
            None,
        )
        .unwrap();
    crate::common::edit_workspace(
        &session,
        &format!(
            r#"[catalogs.locked]
type="directory"
uri='{}'
read_only=true"#,
            sibling.display()
        ),
    );
    let denied = session
        .execute_sql("DROP TABLE locked.keep PURGE", None)
        .unwrap_err();
    assert_eq!(denied.code, ErrorCode::AccessDenied);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(sibling.join("keep"), mount.join("linked")).unwrap();
        let denied = session
            .execute_sql("DROP TABLE linked PURGE", None)
            .unwrap_err();
        assert_eq!(denied.code, ErrorCode::AccessDenied);
        assert!(sibling.join("keep").exists());
    }
    crate::common::edit_workspace(&session, "{}");
    assert!(session.catalog.get_table("cached").is_none());
    assert_eq!(
        session
            .execute_sql("SELECT * FROM cached", None)
            .unwrap_err()
            .code,
        ErrorCode::TableNotFound
    );
    assert!(mount.join("cached").exists());
    assert_eq!(
        session
            .execute_sql("SELECT id FROM unaffected", Some(10))
            .unwrap()
            .rows,
        vec![vec![json!(42)]]
    );
}

#[test]
fn explicitly_qualified_creates_use_the_named_mount_without_use() {
    let dir = common::test_dir::TestDir::new("named-create");
    let lake = dir.join("lake");
    let native = dir.join("native");
    std::fs::create_dir(&lake).unwrap();
    std::fs::create_dir(&native).unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    crate::common::edit_workspace(
        &control,
        &format!(
            r#"[catalogs.d]
type="directory"
uri='{}'
read_only=false"#,
            lake.display()
        ),
    );
    crate::common::edit_workspace(
        &control,
        &format!(
            r#"[catalogs.native]
type="directory"
uri='{}'
read_only=false"#,
            native.display()
        ),
    );
    control
        .execute_sql("CREATE TABLE d.orders (id INT) USING ICEBERG", None)
        .unwrap();
    assert!(lake.join("orders").join("metadata").is_dir());
    control
        .execute_sql("CREATE TABLE d.ns.receipts (id INT) USING ICEBERG", None)
        .unwrap();
    assert!(lake.join("ns").join("receipts").join("metadata").is_dir());
    control
        .execute_sql(
            "CREATE TABLE native.orders USING GOOSE AS SELECT 42 AS id",
            None,
        )
        .unwrap();
    let selected = control
        .execute_sql("SELECT id FROM native.orders", Some(10))
        .unwrap();
    assert_eq!(selected.rows, vec![vec![serde_json::json!(42)]]);
    let parts: Vec<String> = std::fs::read_dir(native.join("orders"))
        .unwrap()
        .map(|e| e.unwrap().path().to_string_lossy().into_owned())
        .filter(|p| p.ends_with(".goose"))
        .collect();
    assert!(!parts.is_empty());
    let file = goose_lakehouse::GooseFile::open_location(&parts[0], Default::default()).unwrap();
    assert_eq!(file.total_rows(), 1);
}
