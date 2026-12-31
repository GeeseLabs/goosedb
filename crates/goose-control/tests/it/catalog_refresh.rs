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

use std::fs;
use std::path::Path;
use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_session::SessionContext;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;

fn parquet(path: &Path, n: i64) {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(n)]).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![values]).unwrap();
    write_parquet_file(path, &schema, &[batch], 1024).unwrap();
}
#[test]
fn replacing_parquet_and_external_iceberg_commit_refresh_executable_inputs() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    fs::create_dir(&root).unwrap();
    let file = root.join("t.parquet");
    parquet(&file, 10);
    let plane = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    plane
        .catalog
        .register_parquet("t", vec![file.clone()])
        .unwrap();
    let q = "SELECT v FROM t";
    let hit = plane.execute_sql(" SELECT  v FROM t ; ", Some(1)).unwrap();

    assert_eq!(hit.rows, vec![vec![json!(10)]]);
    let replacement = root.join("next.parquet");
    parquet(&replacement, 25);
    fs::rename(replacement, &file).unwrap();
    let fresh = plane.execute_sql(q, Some(1)).unwrap();
    assert_eq!(fresh.rows, vec![vec![json!(25)]]);
    let ice = root.join("ice");
    let ddl = format!(
        "CREATE TABLE ice LOCATION '{}' USING ICEBERG AS SELECT v FROM t",
        ice.display()
    );
    let create = plane.execute_sql(&ddl, None).unwrap();
    let pin = create.sink_summary.unwrap().snapshot_id.unwrap();
    plane
        .catalog
        .register_iceberg("past", &ice, Some(pin))
        .unwrap();
    let sum = "SELECT SUM(v) FROM ice";
    // A second coordinator commits without touching the first one's catalog.
    let other = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    other.catalog.register_iceberg("ice", &ice, None).unwrap();
    other
        .execute_sql("INSERT INTO ice SELECT 7 AS v", None)
        .unwrap();
    let next = plane.execute_sql(sum, Some(1)).unwrap();
    assert_eq!(next.rows, vec![vec![json!(32)]]);
    assert_eq!(
        plane
            .execute_sql("SELECT SUM(v) FROM past", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(25)]]
    );
    plane
        .execute_sql("OPTIMIZE TABLE ice WITH (FORCE true)", None)
        .unwrap();
    plane.execute_sql("INSERT INTO ice SELECT 3", None).unwrap();
    assert_eq!(plane.execute_sql(sum, Some(1)).unwrap().rows, [[json!(35)]]);
    let past = plane.catalog.get_table("past").unwrap();
    assert_eq!(past.pinned_snapshot_id(), Some(pin));
    let historical = plane.execute_sql("SELECT v FROM past", Some(2)).unwrap();
    assert_eq!(historical.rows, [[json!(25)]]);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn iceberg_refresh_replaces_inherited_identity_columns_with_the_active_layout() {
    let root = tempfile::tempdir().unwrap();
    for (name, layout) in [("bucketed", "PARTITION BY (bucket(4, id))"), ("plain", "")] {
        let table = root.path().join(name);
        let mut writer = SessionContext::new();
        writer.execute_etl_sql(&format!(
            "CREATE TABLE {name} (id INT) USING ICEBERG LOCATION '{}' PARTITION BY (id) AS SELECT 1 AS id",
            table.display()
        )).unwrap();
        let plane = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        });
        let initial = plane.catalog.register_iceberg(name, &table, None).unwrap();
        assert_eq!(initial.partition_by, ["id"]);
        writer.execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE {name} (id INT) USING ICEBERG LOCATION '{}' {layout} AS SELECT 2 AS id",
            table.display()
        )).unwrap();
        let query = format!("SELECT id FROM {name} ORDER BY id");
        assert_eq!(
            plane.execute_sql(&query, Some(10)).unwrap().rows,
            [vec![json!(2)]]
        );
        assert!(
            plane
                .catalog
                .get_table(name)
                .unwrap()
                .partition_by
                .is_empty()
        );
        for (mode, value) in [("OVERWRITE", 3), ("INTO", 4)] {
            plane
                .execute_sql(&format!("INSERT {mode} {name} SELECT {value} AS id"), None)
                .unwrap();
            let metadata = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
            assert_eq!(metadata.default_spec_id, 1);
            let source = IcebergTableSource::open(name, &table, None).unwrap();
            for file in source.try_data_files().unwrap() {
                if layout.is_empty() {
                    assert!(file.partition.is_empty());
                } else {
                    assert!(matches!(
                        file.partition["id_bucket_4"],
                        Some(ScalarValue::Int32(0..=3))
                    ));
                }
            }
        }
        assert_eq!(
            plane.execute_sql(&query, Some(10)).unwrap().rows,
            [vec![json!(3)], vec![json!(4)]]
        );
    }
}

#[test]
fn refresh_only_probes_referenced_tables() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    fs::create_dir(&root).unwrap();
    let file = root.join("a.parquet");
    let unused = root.join("b.parquet");
    parquet(&file, 1);
    parquet(&unused, 2);
    let plane = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    plane.catalog.register_parquet("a", vec![file]).unwrap();
    plane
        .catalog
        .register_parquet("b", vec![unused.clone()])
        .unwrap();
    let sql = "SELECT v FROM a";
    plane.execute_sql(sql, None).unwrap();
    fs::remove_file(&unused).unwrap();
    assert_eq!(
        plane.execute_sql(sql, Some(1)).unwrap().rows,
        vec![vec![json!(1)]]
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn registered_directories_and_globs_observe_new_files_and_subquery_dependencies() {
    for location in [".", "*.parquet"] {
        let root = std::env::temp_dir().join(goose_io::new_run_id());
        fs::create_dir(&root).unwrap();
        parquet(&root.join("one.parquet"), 1);
        let plane = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        });
        plane
            .catalog
            .register_parquet_locations(
                "items",
                vec![root.join(location).to_string_lossy().into_owned()],
                Default::default(),
            )
            .unwrap();
        let sql = "SELECT (SELECT SUM(v) FROM items) AS amount";
        assert_eq!(
            plane.execute_sql(sql, Some(1)).unwrap().rows,
            vec![vec![json!(1)]]
        );
        parquet(&root.join("two.parquet"), 2);
        let q = plane.execute_sql(sql, Some(1)).unwrap();
        assert_eq!(q.rows, vec![vec![json!(3)]]);

        parquet(&root.join("three.parquet"), 4);
        let q2 = plane.execute_sql(sql, Some(1)).unwrap();
        assert_eq!(q2.rows, vec![vec![json!(7)]]);
        fs::remove_dir_all(root).unwrap();
    }
}

fn lake_workspace(warehouse: &Path) -> String {
    format!(
        "[catalogs.lake]\ntype=\"iceberg\"\nuri={}\nread_only=false\n",
        json!(warehouse)
    )
}

fn lake_session(workspace: &str) -> SessionContext {
    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(
        workspace,
        goose_lakehouse::workspace::TrustPosture::TrustedHost,
    )
    .unwrap();
    ctx
}

fn lake_control(workspace: &str) -> ControlPlane {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .apply_workspace(
            &goose_lakehouse::workspace::WorkspaceSpec::parse(workspace).unwrap(),
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    control
}

fn count(control: &ControlPlane, table: &str) -> serde_json::Value {
    control
        .execute_sql(&format!("SELECT COUNT(*) FROM {table}"), Some(1))
        .unwrap()
        .rows[0][0]
        .clone()
}

/// The catalog pointer is the only source of truth for a mounted table: reads and writes
/// observe commits from another writer, and an uncommitted metadata file is never picked up.
#[test]
fn mounted_tables_follow_external_pointer_commits_on_reads_and_writes() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("lake");
    let workspace = lake_workspace(&warehouse);
    let control = lake_control(&workspace);
    control
        .execute_sql(
            "CREATE TABLE lake.raw.orders AS SELECT CAST(1 AS BIGINT) AS id",
            None,
        )
        .unwrap();
    control
        .execute_sql("CREATE TABLE lake.curated.t (id BIGINT)", None)
        .unwrap();
    assert_eq!(count(&control, "lake.raw.orders"), json!(1));

    // An uncommitted metadata file from a failed writer sorts after every committed one.
    let orders_dir = fs::read_dir(warehouse.join("raw"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "orders" || n.starts_with("orders-"))
        })
        .unwrap();
    let metadata = orders_dir.join("metadata");
    let committed = fs::read_dir(&metadata)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().ends_with(".metadata.json"))
        .unwrap();
    let mut orphan: serde_json::Value =
        serde_json::from_slice(&fs::read(&committed).unwrap()).unwrap();
    orphan["current-snapshot-id"] = json!(-1);
    orphan["snapshots"] = json!([]);
    orphan["snapshot-log"] = json!([]);
    orphan["refs"] = json!({});
    fs::write(
        metadata.join("v999.metadata.json"),
        serde_json::to_vec(&orphan).unwrap(),
    )
    .unwrap();

    // A second coordinator that already opened the table follows the same commits.
    let reader = lake_control(&workspace);
    assert_eq!(count(&reader, "lake.raw.orders"), json!(1));
    let mut external = lake_session(&workspace);
    external
        .execute_etl_sql("INSERT INTO lake.raw.orders VALUES (2), (3)")
        .unwrap();

    assert_eq!(count(&control, "lake.raw.orders"), json!(3));
    assert_eq!(count(&reader, "lake.raw.orders"), json!(3));
    control
        .execute_sql(
            "INSERT INTO lake.curated.t SELECT id FROM lake.raw.orders",
            None,
        )
        .unwrap();
    assert_eq!(count(&control, "lake.curated.t"), json!(3));
    external
        .execute_etl_sql("INSERT INTO lake.raw.orders VALUES (4)")
        .unwrap();
    control
        .execute_sql(
            "CREATE TABLE lake.curated.copy AS SELECT * FROM lake.raw.orders",
            None,
        )
        .unwrap();
    assert_eq!(count(&control, "lake.curated.copy"), json!(4));

    external
        .execute_etl_sql("DROP TABLE lake.raw.orders")
        .unwrap();
    assert!(
        control
            .execute_sql("SELECT COUNT(*) FROM lake.raw.orders", None)
            .is_err()
    );
}

/// Tables and views another writer creates after startup are visible on first use, and a
/// name with both a table and a view pointer fails closed.
#[test]
fn mounted_catalogs_discover_new_objects_and_reject_ambiguous_names() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("lake");
    let workspace = lake_workspace(&warehouse);
    let control = lake_control(&workspace);
    control
        .execute_sql("CREATE TABLE lake.raw.seed AS SELECT 1 AS id", None)
        .unwrap();
    assert_eq!(count(&control, "lake.raw.seed"), json!(1));

    let mut external = lake_session(&workspace);
    external
        .execute_etl_sql("CREATE TABLE lake.raw.fresh AS SELECT 5 AS id UNION ALL SELECT 6")
        .unwrap();
    external
        .execute_etl_sql(
            "CREATE VIEW lake.raw.fresh_v AS SELECT id FROM lake.raw.fresh WHERE id > 5",
        )
        .unwrap();
    assert_eq!(count(&control, "lake.raw.fresh"), json!(2));
    assert_eq!(count(&control, "lake.raw.fresh_v"), json!(1));
    control
        .execute_sql(
            "CREATE TABLE lake.raw.derived AS SELECT * FROM lake.raw.fresh_v",
            None,
        )
        .unwrap();
    assert_eq!(count(&control, "lake.raw.derived"), json!(1));

    // Another writer races a view pointer onto an existing table name.
    let views = warehouse.join("_catalog/views/raw");
    let view_pointer = fs::read(views.join("fresh_v.json")).unwrap();
    fs::write(views.join("fresh.json"), view_pointer).unwrap();
    for sql in [
        "SELECT COUNT(*) FROM lake.raw.fresh",
        "INSERT INTO lake.raw.seed SELECT id FROM lake.raw.fresh",
        "CREATE TABLE lake.raw.other AS SELECT * FROM lake.raw.fresh",
    ] {
        let error = control.execute_sql(sql, None).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::InvalidSql,
            "{sql}: {error}"
        );
        assert!(
            error.message.contains("both a table and a view"),
            "{sql}: {error}"
        );
    }
    assert_eq!(count(&control, "lake.raw.seed"), json!(1));
}

/// A write reads the latest commit of a registered source table, as a query does.
#[test]
fn writes_refresh_registered_sources_but_not_their_own_target() {
    let root = tempfile::tempdir().unwrap();
    let config = || ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    };
    let ice = root.path().join("src");
    let plane = ControlPlane::new(config());
    plane
        .execute_sql(
            &format!(
                "CREATE TABLE src LOCATION '{}' USING ICEBERG AS SELECT CAST(1 AS BIGINT) AS v",
                ice.display()
            ),
            None,
        )
        .unwrap();
    let other = ControlPlane::new(config());
    other.catalog.register_iceberg("src", &ice, None).unwrap();
    other
        .execute_sql("INSERT INTO src SELECT CAST(2 AS BIGINT) AS v", None)
        .unwrap();

    let dst = root.path().join("dst");
    plane
        .execute_sql(
            &format!(
                "CREATE TABLE dst LOCATION '{}' USING ICEBERG AS SELECT v FROM src",
                dst.display()
            ),
            None,
        )
        .unwrap();
    assert_eq!(
        plane
            .execute_sql("SELECT SUM(v) FROM dst", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(3)]]
    );
    other
        .execute_sql("INSERT INTO src SELECT CAST(4 AS BIGINT) AS v", None)
        .unwrap();
    plane
        .execute_sql("INSERT INTO dst SELECT v FROM src WHERE v > 1", None)
        .unwrap();
    assert_eq!(
        plane
            .execute_sql("SELECT SUM(v) FROM dst", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(9)]]
    );
}

/// Statements that only bind against the new schema, and statements that describe or explain
/// a mounted table, see another writer's schema change, drop or conflicting view.
#[test]
fn mounted_tables_follow_external_schema_changes_in_every_statement() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("lake");
    let workspace = lake_workspace(&warehouse);
    let control = lake_control(&workspace);
    control
        .execute_sql(
            "CREATE TABLE lake.raw.orders AS SELECT CAST(1 AS BIGINT) AS id",
            None,
        )
        .unwrap();
    control
        .execute_sql(
            "CREATE VIEW lake.raw.orders_v AS SELECT * FROM lake.raw.orders",
            None,
        )
        .unwrap();
    assert_eq!(count(&control, "lake.raw.orders"), json!(1));
    assert_eq!(count(&control, "lake.raw.orders_v"), json!(1));
    let describe = |table: &str| {
        control
            .execute_sql(&format!("DESCRIBE {table}"), Some(100))
            .unwrap()
            .rows
            .iter()
            .map(|row| row[0].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(describe("lake.raw.orders"), vec![json!("id")]);

    let mut external = lake_session(&workspace);
    external
        .execute_etl_sql(
            "CREATE OR REPLACE TABLE lake.raw.orders AS \
             SELECT CAST(2 AS BIGINT) AS id, CAST(150 AS BIGINT) AS discount_cents",
        )
        .unwrap();

    assert_eq!(
        control
            .execute_sql("SELECT id, discount_cents FROM lake.raw.orders", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(2), json!(150)]]
    );
    control
        .execute_sql(
            "CREATE TABLE lake.curated.discounts AS SELECT discount_cents FROM lake.raw.orders",
            None,
        )
        .unwrap();
    assert_eq!(count(&control, "lake.curated.discounts"), json!(1));
    assert_eq!(
        describe("lake.raw.orders"),
        vec![json!("id"), json!("discount_cents")]
    );
    assert_eq!(
        control
            .execute_sql("SELECT discount_cents FROM lake.raw.orders_v", Some(1))
            .unwrap()
            .rows,
        vec![vec![json!(150)]]
    );

    // A conflicting view pointer and a drop reach DESCRIBE and EXPLAIN too.
    let views = warehouse.join("_catalog/views/raw");
    fs::write(
        views.join("orders.json"),
        fs::read(views.join("orders_v.json")).unwrap(),
    )
    .unwrap();
    for sql in [
        "DESCRIBE lake.raw.orders",
        "EXPLAIN SELECT * FROM lake.raw.orders",
    ] {
        let error = control.execute_sql(sql, Some(10)).unwrap_err();
        assert!(
            error.message.contains("both a table and a view"),
            "{sql}: {error}"
        );
    }
    fs::remove_file(views.join("orders.json")).unwrap();
    assert_eq!(count(&control, "lake.raw.orders"), json!(1));
    external
        .execute_etl_sql("DROP TABLE lake.raw.orders")
        .unwrap();
    for sql in [
        "DESCRIBE lake.raw.orders",
        "EXPLAIN SELECT * FROM lake.raw.orders",
    ] {
        assert!(control.execute_sql(sql, Some(10)).is_err(), "{sql}");
    }
}

#[test]
fn persistent_and_temp_views_share_principal_current_user_ssot() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("lake");
    let workspace = lake_workspace(&warehouse);
    let mut setup = lake_session(&workspace);
    setup
        .execute_etl_sql(
            "CREATE VIEW lake.raw.who_am_i AS \
             SELECT current_user AS u, pg_catalog.current_user AS pgu",
        )
        .unwrap();
    setup
        .execute_etl_sql(
            "CREATE VIEW lake.raw.who_am_i_nested AS \
             SELECT u, pgu FROM lake.raw.who_am_i",
        )
        .unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "test".into(),
        allow_local_paths: true,
        ..Default::default()
    });
    control
        .apply_workspace(
            &goose_lakehouse::workspace::WorkspaceSpec::parse(&workspace).unwrap(),
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();

    let mut alice = control.clone();
    std::sync::Arc::make_mut(alice.principal_mut_for_test()).subject = "alice".to_owned();
    alice
        .execute_sql(
            "CREATE TEMP VIEW tmp_who_am_i AS \
             SELECT current_user AS u, pg_catalog.current_user AS pgu",
            None,
        )
        .unwrap();
    alice
        .execute_sql(
            "CREATE TEMP VIEW tmp_who_am_i_nested AS \
             SELECT u, pgu FROM tmp_who_am_i",
            None,
        )
        .unwrap();
    assert_eq!(
        alice
            .execute_sql(
                "SELECT current_user, l.u, l.pgu, ln.u, ln.pgu, t.u, t.pgu, tn.u, tn.pgu \
                 FROM lake.raw.who_am_i l \
                 CROSS JOIN lake.raw.who_am_i_nested ln \
                 CROSS JOIN tmp_who_am_i t \
                 CROSS JOIN tmp_who_am_i_nested tn",
                Some(10),
            )
            .unwrap()
            .rows,
        vec![vec![
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
            json!("alice"),
        ]]
    );

    let alice_overlay = alice.session_overlay();
    alice_overlay
        .execute_sql(
            "CREATE TEMP VIEW overlay_who_am_i AS \
             SELECT current_user AS u, pg_catalog.current_user AS pgu",
            None,
        )
        .unwrap();
    assert_eq!(
        alice_overlay
            .execute_sql(
                "SELECT current_user, u, pgu FROM overlay_who_am_i",
                Some(10),
            )
            .unwrap()
            .rows,
        vec![vec![json!("alice"), json!("alice"), json!("alice")]]
    );

    // Direct `ControlPlane::execute_sql` with a principal subject must preserve statement-scoped
    // ad-hoc scan sources (such as `range(...)`) registered during principal binding.
    assert_eq!(
        alice
            .execute_sql(
                "SELECT current_user, i FROM range(3) t(i) ORDER BY i",
                Some(10),
            )
            .unwrap()
            .rows,
        vec![
            vec![json!("alice"), json!(0)],
            vec![json!("alice"), json!(1)],
            vec![json!("alice"), json!(2)],
        ]
    );

    let mut bob = control.clone();
    std::sync::Arc::make_mut(bob.principal_mut_for_test()).subject = "bob".to_owned();
    assert_eq!(
        bob.execute_sql(
            "SELECT current_user, l.u, l.pgu, ln.u, ln.pgu, t.u, t.pgu, tn.u, tn.pgu \
             FROM lake.raw.who_am_i l \
             CROSS JOIN lake.raw.who_am_i_nested ln \
             CROSS JOIN tmp_who_am_i t \
             CROSS JOIN tmp_who_am_i_nested tn",
            Some(10),
        )
        .unwrap()
        .rows,
        vec![vec![
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
            json!("bob"),
        ]]
    );
}
