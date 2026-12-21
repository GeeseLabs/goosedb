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

use goose_ir::ScalarValue;
use goose_sample::SampleDataset;
use goose_sql::SchemaProvider;

use crate::WorkspaceTestExt;
use crate::prelude::*;

fn rows_for(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("{sql} did not return rows");
    };
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows).map(|row| {
                batch
                    .columns
                    .iter()
                    .map(|col| col.get_scalar(row))
                    .collect()
            })
        })
        .collect()
}

#[test]
fn builtin_sample_catalog_lists_names_and_rejects_writes() {
    let mut ctx = SessionContext::new();
    assert!(rows_for(&mut ctx, "SHOW TABLES").is_empty());
    assert_eq!(
        rows_for(&mut ctx, "SHOW CATALOGS"),
        vec![
            vec![
                ScalarValue::Utf8("memory".into()),
                ScalarValue::Utf8("memory".into()),
                ScalarValue::Utf8("memory://".into()),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
            ],
            vec![
                ScalarValue::Utf8("sample".into()),
                ScalarValue::Utf8("sample".into()),
                ScalarValue::Utf8("sample://*".into()),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
            ],
        ]
    );
    let all = rows_for(&mut ctx, "SHOW TABLES FROM sample");
    let mut total = 0;
    for ds in SampleDataset::ALL {
        let ns = ds.as_str();
        let scoped = rows_for(&mut ctx, &format!("SHOW TABLES FROM sample.{ns}"));
        assert_eq!(scoped.len(), ds.tables().len());
        for table in ds.tables() {
            let row = vec![
                ScalarValue::Utf8((*table).into()),
                ScalarValue::Utf8(ns.into()),
            ];
            assert!(scoped.contains(&row) && all.contains(&row));
        }
        total += scoped.len();
    }
    assert_eq!(all.len(), total);
    assert!(
        ctx.execute_etl_sql("SHOW TABLES FROM sample.missing")
            .is_err()
    );
    assert_eq!(
        rows_for(&mut ctx, "SELECT COUNT(*) FROM SAMPLE.TPCH.LINEITEM")[0][0],
        ScalarValue::Int64(60_000)
    );
    for sql in [
        "CREATE TABLE sample.tpch.new_table (id INT)",
        "CREATE TEMP TABLE sample.tpch.tmp AS SELECT 1",
        "CREATE TABLE IF NOT EXISTS sample.tpch.orders AS SELECT 1",
        "INSERT INTO sample.tpch.lineitem VALUES (1)",
        "COPY (SELECT 1) TO 'sample.tpch.lineitem' (FORMAT parquet)",
        "COPY (SELECT 1) TO 'sample://tpch/lineitem' (FORMAT parquet)",
        "DROP TABLE IF EXISTS sample.tpch.missing",
        "OPTIMIZE TABLE sample.tpch.lineitem",
        "CALL load_sample('telemetry', table='users', catalog='sample')",
    ] {
        let error = ctx.execute_etl_sql(sql).unwrap_err();
        assert!(error.message.contains("read-only"), "{sql}: {error}");
    }
    assert!(rows_for(&mut ctx, "SHOW TABLES").is_empty());
}

#[test]
fn sample_queries_use_session_tables_and_explicit_mounts_first() {
    let mut ctx = SessionContext::new();
    let builtin = rows_for(&mut ctx, "CALL sample_query('tpch', 6)");
    assert!(!builtin[0][0].is_null());
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE lineitem AS SELECT * FROM sample.tpch.lineitem WHERE FALSE",
    )
    .unwrap();
    assert!(rows_for(&mut ctx, "CALL sample_query('tpch', 6)")[0][0].is_null());
    ctx.execute_etl_sql("DROP TABLE lineitem").unwrap();
    ctx.edit_workspace(
        r#"[defaults]
catalog="tiny"
[catalogs.tiny]
type="sample"
dataset="tpch"
sf=0"#,
    )
    .unwrap();
    assert!(rows_for(&mut ctx, "CALL sample_query('tpch', 6)")[0][0].is_null());
    ctx.edit_workspace(
        r#"[catalogs.sample]
type="sample"
dataset="market""#,
    )
    .unwrap();
    assert!(
        ctx.execute_etl_sql("SELECT * FROM sample.tpch.lineitem")
            .is_err()
    );
    assert!(ctx.execute_etl_sql("CALL sample_query('tpch', 6)").is_err());
    assert!(!rows_for(&mut ctx, "SELECT * FROM sample.trades LIMIT 1").is_empty());
    ctx.edit_workspace("{}").unwrap();
    assert_eq!(rows_for(&mut ctx, "CALL sample_query('tpch', 6)"), builtin);
}

#[test]
fn workspace_preserves_implicit_sample_and_requires_delegated_credentials() {
    let mut ctx = SessionContext::new();
    ctx.edit_workspace("[defaults]\ncatalog='sample.tpch'")
        .unwrap();
    assert_eq!(
        ctx.workspace().defaults.catalog.as_deref(),
        Some("sample.tpch")
    );
    assert_eq!(
        rows_for(&mut ctx, r#"SELECT COUNT(*) FROM sample."TPCH"."LINEITEM""#)[0][0],
        ScalarValue::Int64(60000)
    );
    for (kind, uri, auth) in [
        ("iceberg_rest", "https://catalog.example", "passthrough"),
        ("directory", "s3://example/warehouse", "oidc_sts"),
    ] {
        let details = if auth == "oidc_sts" {
            "role_arn='arn:aws:iam::123456789012:role/reader'\nregion='us-east-1'"
        } else {
            ""
        };
        ctx.edit_workspace(&format!(
            r#"[auth.delegated]
type="{auth}"
{details}
[catalogs.remote]
type="{kind}"
uri="{uri}"
auth="delegated"
read_only=false"#
        ))
        .unwrap();
        let read = ctx.inspect_mount_table("remote", None, "events", "remote.events");
        assert_eq!(read.err().unwrap().code, goose_ir::ErrorCode::AuthRequired);
        let drop = ctx.drop_mounted_table("remote.events", true, false);
        assert_eq!(drop.unwrap_err().code, goose_ir::ErrorCode::AuthRequired);
    }
}

#[test]
fn writable_sample_alias_shadows_the_builtin_until_detach() {
    let dir = std::env::temp_dir().join(format!("sample-alias-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut ctx = SessionContext::new();
    ctx.edit_workspace(&format!(
        r#"[catalogs.sample]
type="directory"
uri="{}"
read_only=false"#,
        dir.to_string_lossy().replace('\\', "\\\\")
    ))
    .unwrap();
    ctx.execute_etl_sql("CREATE TABLE sample.local_data USING GOOSE AS SELECT 17 AS id")
        .unwrap();
    assert_eq!(
        rows_for(&mut ctx, "SELECT id FROM sample.local_data")[0][0],
        ScalarValue::Int64(17)
    );
    ctx.execute_etl_sql("DROP TABLE sample.local_data PURGE")
        .unwrap();
    ctx.edit_workspace("{}").unwrap();
    assert_eq!(
        rows_for(&mut ctx, "SELECT COUNT(*) FROM sample.tpch.lineitem")[0][0],
        ScalarValue::Int64(60_000)
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sample_import_preflights_conflicts_and_respects_target_options() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE a_nation_b AS SELECT 99 AS n")
        .unwrap();
    let load = "CALL load_sample('tpch', 0.01, tables = ('region', 'nation'), prefix = 'a_', suffix = '_b'";
    let err = ctx.execute_etl_sql(&format!("{load})")).unwrap_err();
    assert!(err.message.contains("a_nation_b"));
    assert!(!ctx.catalog().contains_key("a_region_b"));

    let results = rows_for(&mut ctx, &format!("{load}, if_not_exists = true)"));
    assert_eq!(results[0][1], ScalarValue::Int64(5));
    assert_eq!(results[1][4].to_string(), "skipped");
    assert_eq!(
        rows_for(&mut ctx, "SELECT n FROM a_nation_b"),
        vec![vec![ScalarValue::Int64(99)]]
    );

    let results = rows_for(
        &mut ctx,
        &format!("{load}, overwrite => true, format = 'memory')"),
    );
    assert_eq!(results[1][1], ScalarValue::Int64(25));
    assert_eq!(
        rows_for(&mut ctx, "SELECT count(*) FROM a_nation_b")[0][0],
        ScalarValue::Int64(25)
    );
    ctx.edit_workspace(
        r#"[defaults]
catalog="tpch"
[catalogs.tpch]
type="sample"
dataset="tpch"
sf=0.01
seed=42"#,
    )
    .unwrap();
    let err = ctx
        .execute_etl_sql("CALL load_sample('tpch', 0.01, prefix = 'missing_')")
        .unwrap_err();
    assert!(err.message.contains("read-only mount"));
    assert!(ctx.table_schema("missing_region").is_none());
    let err = ctx
        .execute_etl_sql(
            "CALL load_sample('tpch', 0.01, table = 'region', prefix = 'other_', DATABASE = TPCH, temp = true)",
        )
        .unwrap_err();
    assert!(err.message.contains("read-only mount"));
    let err = ctx
        .execute_etl_sql("CALL load_sample('market', schema = custom, temp = true)")
        .unwrap_err();
    assert!(err.message.contains("read-only mount"));
    let rows = rows_for(&mut ctx, "CALL load_sample('market', temp = true)");
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows_for(&mut ctx, "SELECT count(*) FROM instruments")[0][0],
        ScalarValue::Int64(64)
    );
}

#[test]
fn sample_scan_functions_and_zero_scale_work_under_confined_policy() {
    let mut ctx =
        SessionContext::new().with_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
    for (sql, expected) in [
        (
            "SELECT count(*) FROM sample('telemetry', 'events', sf => 0)",
            0,
        ),
        (
            "SELECT count(*) FROM sample('tpch', 'lineitem', scale_factor = 0.01, seed => 42)",
            60_000,
        ),
        ("SELECT count(*) FROM sample_datasets()", 3),
        ("SELECT count(*) FROM sample_queries('tpch')", 22),
        ("SELECT count(*) FROM sample_queries()", 30),
        ("SELECT count(*) FROM sample_queries('market')", 4),
    ] {
        assert_eq!(rows_for(&mut ctx, sql)[0][0], ScalarValue::Int64(expected));
    }
    assert!(
        ctx.execute_etl_sql("SELECT * FROM sample('tpch', 'region', sf => 1001)")
            .is_err()
    );
    assert!(
        ctx.execute_etl_sql("CALL load_sample('tpch', 0, location = '/tmp/sample-write-denied')")
            .is_err()
    );
    assert!(ctx.catalog().is_empty());
}

#[test]
fn sample_load_writes_goose_directory_and_single_parquet_targets() {
    let mut ctx = SessionContext::new();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let goose_dir = dir.join("dataset_goose");
    let results = rows_for(
        &mut ctx,
        &format!(
            "CALL load_sample('tpch', 0.01, tables = ('region', 'nation'), format = 'goose', location = '{}')",
            goose_dir.display()
        ),
    );
    assert_eq!(results[1][2].to_string(), "goose");
    let mut reopened = SessionContext::new();
    reopened
        .register_goose("nation", goose_dir.join("nation"))
        .unwrap();
    assert_eq!(
        rows_for(&mut reopened, "SELECT count(*) FROM nation")[0][0],
        ScalarValue::Int64(25)
    );
    let path = dir.join("single.parquet");
    let results = rows_for(
        &mut ctx,
        &format!(
            "CALL load_sample('tpch', 0.01, table = 'region', prefix = 'pq_', location = '{}')",
            path.display()
        ),
    );
    assert_eq!(results[0][2].to_string(), "parquet");
    assert!(path.is_file());

    let root = dir.join("warehouse");
    let results = rows_for(
        &mut ctx,
        &format!(
            "CALL load_sample('tpch', 0.01, table = 'region', prefix = 'lake_', location = '{}')",
            root.display()
        ),
    );
    assert_eq!(results[0][2].to_string(), "iceberg");
    assert_eq!(
        rows_for(&mut ctx, "SELECT count(*) FROM lake_region")[0][0],
        ScalarValue::Int64(5)
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sample_load_rejects_invalid_destinations_and_qualifies_active_database() {
    let mut ctx = SessionContext::new();
    for sql in [
        "CALL load_sample('tpch', 0, table = 'region', format = 'parquet')",
        "CALL load_sample('tpch', 0, table = 'region', database = MISSING)",
    ] {
        assert!(ctx.execute_etl_sql(sql).is_err(), "{sql}");
    }
    assert!(ctx.catalog().is_empty());

    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&root).unwrap();
    ctx.edit_workspace(&format!(
        r#"[defaults]
catalog="lake"
[catalogs.lake]
type="directory"
uri="{}"
read_only=false
[catalogs.tpch]
type="sample"
dataset="tpch""#,
        root.to_string_lossy().replace('\\', "\\\\")
    ))
    .unwrap();
    let rows = rows_for(
        &mut ctx,
        "CALL load_sample('tpch', 0, table = 'region', schema = TPCH)",
    );
    assert_eq!(rows[0][0].to_string(), "lake.tpch.region");
    assert!(root.join("tpch/region/metadata").is_dir());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn sample_import_preflights_all_physical_target_conflicts() {
    let mut ctx = SessionContext::new();
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&root).unwrap();
    let file = root.join("sample.parquet");
    let start = "CALL load_sample('tpch', 0, tables = ('region', 'nation')";
    let sql = format!("{start}, location = '{}')", file.display());
    assert!(
        ctx.execute_etl_sql(&sql)
            .unwrap_err()
            .message
            .contains("single file")
    );
    assert!(!file.exists());

    let load = format!("{start}, location = '{}'", root.display());
    let nation = root.join("nation");
    std::fs::write(&nation, "existing file").unwrap();
    let err = ctx
        .execute_etl_sql(&format!("{load}, overwrite = true)"))
        .unwrap_err();
    assert!(err.message.contains("not a directory"));
    assert!(!root.join("region").exists());
    assert_eq!(std::fs::read_to_string(&nation).unwrap(), "existing file");

    std::fs::remove_file(&nation).unwrap();
    std::fs::create_dir_all(nation.join("metadata")).unwrap();
    let err = ctx.execute_etl_sql(&format!("{load})")).unwrap_err();
    assert!(err.message.contains("nation") && err.message.contains("already exists"));
    assert!(!root.join("region").exists());
    assert!(ctx.catalog().is_empty());
    let rows = rows_for(&mut ctx, &format!("{load}, if_not_exists = true)"));
    assert_eq!(rows[0][4].to_string(), "loaded");
    assert_eq!(rows[1][4].to_string(), "skipped");
    std::fs::remove_dir_all(root).unwrap();
}
