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

//! End-to-end integration and negative-path boundary coverage for format-neutral
//! `CommitGovernance` (`expected_version`, `commit.*`, `WriteOrigin`, `goose.managed_by`) and
//! format-general built-in CAS catalogs (`type = "cas"` / `_catalog/`).

use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_lakehouse::governance::MANAGED_BY_PROPERTY;
use goose_lakehouse::governance::WriteOriginWire;
use goose_lakehouse::workspace::TrustPosture;
use goose_session::SessionContext;

use crate::query_rows;

fn str_val(v: &str) -> ScalarValue {
    ScalarValue::Utf8(v.to_owned())
}

#[test]
fn cas_catalog_multi_format_lifecycle_introspection_and_commit_governance() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("lake");
    let external = dir.path().join("external");
    std::fs::create_dir_all(&warehouse).unwrap();
    std::fs::create_dir_all(&external).unwrap();

    let ws_toml = format!(
        r#"version = 1
[defaults]
catalog = "lake.sales"

[catalogs.lake]
type = "cas"
uri = "{}"
read_only = false
"#,
        warehouse.to_string_lossy().replace('\\', "/")
    );

    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(&ws_toml, TrustPosture::TrustedHost)
        .unwrap();

    // 0. `type = "cas"` preserves `"cas"` in `system.catalogs` and `SHOW CATALOGS`, while `type =
    //    "iceberg"` continues reporting `"iceberg"`.
    assert_eq!(
        query_rows(
            &ctx,
            "SELECT catalog_name, catalog_type, read_only FROM system.catalogs WHERE catalog_name = 'lake'",
        ),
        vec![vec![
            str_val("lake"),
            str_val("cas"),
            ScalarValue::Boolean(false)
        ]]
    );
    assert!(query_rows(&ctx, "SHOW CATALOGS").contains(&vec![
        str_val("lake"),
        str_val("cas"),
        ScalarValue::Boolean(false),
    ]));
    {
        let ice_dir = dir.path().join("ice_wh");
        std::fs::create_dir_all(&ice_dir).unwrap();
        let mixed_toml = format!(
            r#"version = 1
[catalogs.cas_wh]
type = "cas"
uri = "{}"
read_only = true

[catalogs.ice_wh]
type = "iceberg"
uri = "{}"
read_only = true

[profiles.flip.catalogs.cas_wh]
type = "iceberg"

[profiles.flip.catalogs.ice_wh]
type = "cas"
"#,
            warehouse.to_string_lossy().replace('\\', "/"),
            ice_dir.to_string_lossy().replace('\\', "/"),
        );
        let base_spec = goose_lakehouse::workspace::parse_str(
            &mixed_toml,
            goose_lakehouse::workspace::WorkspaceFormat::Toml,
        )
        .unwrap();
        let default_spec = base_spec.clone().resolve_profile(None).unwrap();
        let json_rendered = goose_lakehouse::workspace::to_string(
            &default_spec,
            goose_lakehouse::workspace::WorkspaceFormat::Json,
        )
        .unwrap();
        assert!(
            json_rendered.contains("\"type\": \"cas\""),
            "{json_rendered}"
        );
        let wire_roundtrip = goose_lakehouse::workspace::parse_str(
            &json_rendered,
            goose_lakehouse::workspace::WorkspaceFormat::Json,
        )
        .unwrap();
        let mut mixed_ctx = SessionContext::new();
        mixed_ctx
            .apply_workspace(&wire_roundtrip, TrustPosture::TrustedHost)
            .unwrap();
        assert_eq!(
            query_rows(
                &mixed_ctx,
                "SELECT catalog_name, catalog_type FROM system.catalogs \
                 WHERE catalog_name IN ('cas_wh', 'ice_wh') ORDER BY catalog_name",
            ),
            vec![
                vec![str_val("cas_wh"), str_val("cas")],
                vec![str_val("ice_wh"), str_val("iceberg")],
            ]
        );
        let flipped_spec = base_spec.resolve_profile(Some("flip")).unwrap();
        mixed_ctx
            .apply_workspace(&flipped_spec, TrustPosture::TrustedHost)
            .unwrap();
        assert_eq!(
            query_rows(
                &mixed_ctx,
                "SELECT catalog_name, catalog_type FROM system.catalogs \
                 WHERE catalog_name IN ('cas_wh', 'ice_wh') ORDER BY catalog_name",
            ),
            vec![
                vec![str_val("cas_wh"), str_val("iceberg")],
                vec![str_val("ice_wh"), str_val("cas")],
            ]
        );
    }

    // 1. Default CREATE TABLE without USING in a `type = "cas"` catalog defaults to Iceberg, while
    //    USING parquet and USING goose write generic CAS pointers under `_catalog/`.
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.ice_orders AS SELECT 1::BIGINT AS id, 'ice'::VARCHAR AS src",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.pq_orders USING parquet WITH ('tier' = 'bronze') \
         AS SELECT 1::BIGINT AS id, 100::BIGINT AS amount",
    )
    .unwrap();

    // 2. Squatting `goose.managed_by` from Adhoc or a mismatched Managed writer fails closed on
    //    generic CAS tables before publishing any pointer.
    let squat_adhoc = ctx
        .execute_etl_sql(
            "CREATE TABLE lake.sales.gs_orders USING goose WITH ('goose.managed_by' = 'gooseflow') \
             AS SELECT 1::BIGINT AS id, 'v1'::VARCHAR AS tag",
        )
        .unwrap_err();
    assert_eq!(squat_adhoc.code, ErrorCode::AccessDenied);
    assert!(
        !warehouse
            .join("_catalog/tables/sales/gs_orders.json")
            .exists(),
        "rejected squatted table must not create a pointer"
    );

    ctx.set_write_origin(WriteOriginWire::Managed("other_pipeline".into()));
    let squat_other = ctx
        .execute_etl_sql(
            "CREATE TABLE lake.sales.gs_orders USING goose WITH ('goose.managed_by' = 'gooseflow') \
             AS SELECT 1::BIGINT AS id, 'v1'::VARCHAR AS tag",
        )
        .unwrap_err();
    assert_eq!(squat_other.code, ErrorCode::AccessDenied);

    // Authorized Managed writer stamps `goose.managed_by` automatically and creates
    // `_catalog/catalog_meta.json`.
    ctx.set_write_origin(WriteOriginWire::Managed("gooseflow".into()));
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.gs_orders USING goose WITH ('tier' = 'gold') \
         AS SELECT 1::BIGINT AS id, 'g1'::VARCHAR AS tag",
    )
    .unwrap();
    ctx.set_write_origin(WriteOriginWire::Adhoc);

    let meta_text = std::fs::read_to_string(warehouse.join("_catalog/catalog_meta.json"))
        .expect("_catalog/catalog_meta.json must exist");
    let loaded_meta = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        warehouse.to_str().unwrap(),
        goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap()
    .load_catalog_meta()
    .unwrap()
    .expect("typed CatalogMeta must load cleanly");
    assert_eq!(
        loaded_meta.format_version, 1,
        "catalog_meta.json:\n{meta_text}"
    );
    assert_eq!(
        loaded_meta.engine, "goose-cas-catalog",
        "catalog_meta.json:\n{meta_text}"
    );

    // Empty schema-only CREATE TABLE USING parquet + INSERT INTO works in CAS catalog.
    ctx.execute_etl_sql("CREATE TABLE lake.sales.empty_pq (id BIGINT, note VARCHAR) USING parquet")
        .unwrap();
    assert!(query_rows(&ctx, "SELECT * FROM lake.sales.empty_pq").is_empty());
    ctx.execute_etl_sql("INSERT INTO lake.sales.empty_pq VALUES (1, 'seeded')")
        .unwrap();

    // 3. REGISTER TABLE supports parquet, goose, csv, jsonl, and iceberg in `type = "cas"`.
    let ext_pq = external.join("ext.parquet");
    let ext_gs = external.join("ext.goose");
    let ext_csv = external.join("ext.csv");
    let ext_jsonl = external.join("ext.jsonl");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id, 'epq'::VARCHAR AS v) TO '{}' WITH (FORMAT PARQUET)",
        ext_pq.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1::BIGINT AS id, 'egs'::VARCHAR AS v) TO '{}' WITH (FORMAT GOOSE)",
        ext_gs.display()
    ))
    .unwrap();
    std::fs::write(&ext_csv, "id,v\n1,ecsv\n").unwrap();
    std::fs::write(&ext_jsonl, "{\"id\":1,\"v\":\"ejsonl\"}\n").unwrap();

    for (tbl, fmt, path) in [
        ("reg_pq", "parquet", &ext_pq),
        ("reg_gs", "goose", &ext_gs),
        ("reg_csv", "csv", &ext_csv),
        ("reg_jsonl", "jsonl", &ext_jsonl),
    ] {
        ctx.execute_etl_sql(&format!(
            "REGISTER TABLE lake.sales.{tbl} USING {fmt} LOCATION '{}'",
            path.display()
        ))
        .unwrap();
    }

    // 4. Introspection: `system.tables` reports actual format, `system.table_properties` and `SHOW
    //    PROPERTIES FROM` expose generic pointer properties including `goose.managed_by`.
    let table_formats = query_rows(
        &ctx,
        "SELECT table_name, format FROM system.tables \
         WHERE catalog_name = 'lake' AND schema_name = 'sales' \
         ORDER BY table_name",
    );
    assert_eq!(
        table_formats,
        vec![
            vec![str_val("empty_pq"), str_val("parquet")],
            vec![str_val("gs_orders"), str_val("goose")],
            vec![str_val("ice_orders"), str_val("iceberg")],
            vec![str_val("pq_orders"), str_val("parquet")],
            vec![str_val("reg_csv"), str_val("csv")],
            vec![str_val("reg_gs"), str_val("goose")],
            vec![str_val("reg_jsonl"), str_val("jsonl")],
            vec![str_val("reg_pq"), str_val("parquet")],
        ]
    );

    let gs_props = query_rows(&ctx, "SHOW PROPERTIES FROM lake.sales.gs_orders");
    assert_eq!(
        gs_props,
        vec![
            vec![str_val(MANAGED_BY_PROPERTY), str_val("gooseflow")],
            vec![str_val("tier"), str_val("gold")],
        ]
    );

    // Cross-format analytical join across Iceberg + Parquet + Goose + CSV + JSONL in one CAS
    // catalog.
    let joined = query_rows(
        &ctx,
        "SELECT i.src, p.amount, g.tag, rp.v, rg.v, rc.v \
         FROM lake.sales.ice_orders i \
         JOIN lake.sales.pq_orders p USING (id) \
         JOIN lake.sales.gs_orders g USING (id) \
         JOIN lake.sales.reg_pq rp USING (id) \
         JOIN lake.sales.reg_gs rg USING (id) \
         JOIN lake.sales.reg_csv rc USING (id)",
    );
    assert_eq!(
        joined,
        vec![vec![
            str_val("ice"),
            ScalarValue::Int64(100),
            str_val("g1"),
            str_val("epq"),
            str_val("egs"),
            str_val("ecsv"),
        ]]
    );

    // 5. CommitGovernance: canonical `expected_version` & `commit.*` work on Iceberg alongside
    //    `expected_snapshot_id` & `summary.*` aliases; non-Iceberg formats return clean capability
    //    errors.
    let snap_rows = query_rows(
        &ctx,
        "SELECT snapshot_id FROM iceberg_snapshots('lake.sales.ice_orders')",
    );
    let ScalarValue::Int64(snap1) = snap_rows[0][0] else {
        panic!("expected snapshot_id");
    };
    ctx.execute_etl_sql(&format!(
        "INSERT INTO lake.sales.ice_orders \
         WITH (expected_version = {snap1}, 'commit.run_id' = 'r-101') \
         VALUES (2, 'ice2')"
    ))
    .unwrap();
    let snap_rows_after = query_rows(
        &ctx,
        "SELECT snapshot_id FROM iceberg_snapshots('lake.sales.ice_orders') ORDER BY committed_at DESC",
    );
    let ScalarValue::Int64(snap2) = snap_rows_after[0][0] else {
        panic!("expected snap2");
    };
    let stale_err = ctx
        .execute_etl_sql(&format!(
            "INSERT INTO lake.sales.ice_orders WITH (expected_version = {snap1}) VALUES (3, 'stale')"
        ))
        .unwrap_err();
    assert_eq!(stale_err.code, ErrorCode::CasConflict);
    assert_eq!(
        stale_err.message,
        format!("CAS precondition failed: expected version {snap1}, found version {snap2}")
    );
    let empty_cas_err = ctx
        .execute_etl_sql(
            "INSERT INTO lake.sales.ice_orders WITH (expected_version = '0') VALUES (3, 'stale0')",
        )
        .unwrap_err();
    assert_eq!(empty_cas_err.code, ErrorCode::CasConflict);
    assert_eq!(
        empty_cas_err.message,
        format!("CAS precondition failed: expected empty table (version 0), found version {snap2}")
    );
    for msg in [&stale_err.message, &empty_cas_err.message] {
        assert!(
            !msg.contains("Some(") && !msg.contains("None") && !msg.contains("Iceberg"),
            "unexpected raw CAS conflict format: {msg}"
        );
    }

    for (tbl, fmt) in [
        ("lake.sales.pq_orders", "parquet"),
        ("lake.sales.gs_orders", "goose"),
    ] {
        ctx.set_write_origin(WriteOriginWire::Override);
        let cap_err = ctx
            .execute_etl_sql(&format!(
                "INSERT INTO {tbl} WITH (expected_version = 1) VALUES (9, 'x')"
            ))
            .unwrap_err();
        ctx.set_write_origin(WriteOriginWire::Adhoc);
        assert_eq!(cap_err.code, ErrorCode::InvalidSql);
        assert_eq!(
            cap_err.message,
            format!(
                "Table '{tbl}' (format '{fmt}') does not support expected_version commit preconditions"
            )
        );
    }

    // 6. Ownership fencing on generic CAS tables (`goose.managed_by = 'gooseflow'`) across INSERT,
    //    CREATE OR REPLACE, ALTER TABLE SET/UNSET PROPERTIES, RENAME, and DROP TABLE.
    for origin in [
        WriteOriginWire::Adhoc,
        WriteOriginWire::Managed("intruder".into()),
    ] {
        ctx.set_write_origin(origin);
        for blocked_sql in [
            "INSERT INTO lake.sales.gs_orders VALUES (2, 'blocked')",
            "CREATE OR REPLACE TABLE lake.sales.gs_orders USING goose AS SELECT 9::BIGINT AS id, 'bad'::VARCHAR AS tag",
            "ALTER TABLE lake.sales.gs_orders SET PROPERTIES ('tier' = 'hacked')",
            "ALTER TABLE lake.sales.gs_orders UNSET PROPERTIES ('goose.managed_by')",
            "ALTER TABLE lake.sales.gs_orders RENAME TO gs_stolen",
            "DROP TABLE lake.sales.gs_orders",
        ] {
            let err = ctx.execute_etl_sql(blocked_sql).unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::AccessDenied,
                "expected AccessDenied for: {blocked_sql}, got: {err}"
            );
        }
    }

    // Authorized owner mutates, alters properties, and replaces cleanly.
    ctx.set_write_origin(WriteOriginWire::Managed("gooseflow".into()));
    ctx.execute_etl_sql("INSERT INTO lake.sales.gs_orders VALUES (2, 'g2')")
        .unwrap();
    ctx.execute_etl_sql(
        "ALTER TABLE lake.sales.gs_orders SET PROPERTIES ('tier' = 'platinum', 'temp_flag' = '1')",
    )
    .unwrap();
    ctx.execute_etl_sql("ALTER TABLE lake.sales.gs_orders UNSET PROPERTIES ('temp_flag')")
        .unwrap();
    assert_eq!(
        query_rows(&ctx, "SHOW PROPERTIES FROM lake.sales.gs_orders"),
        vec![
            vec![str_val(MANAGED_BY_PROPERTY), str_val("gooseflow")],
            vec![str_val("tier"), str_val("platinum")],
        ]
    );
    assert_eq!(
        query_rows(&ctx, "SELECT id, tag FROM lake.sales.gs_orders ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), str_val("g1")],
            vec![ScalarValue::Int64(2), str_val("g2")],
        ]
    );

    // Unmanaged generic table property updates + missing UNSET guard + DROP TABLE [PURGE].
    ctx.set_write_origin(WriteOriginWire::Adhoc);
    ctx.execute_etl_sql("ALTER TABLE lake.sales.pq_orders SET PROPERTIES ('owner' = 'bi')")
        .unwrap();
    assert!(
        ctx.execute_etl_sql("ALTER TABLE lake.sales.pq_orders UNSET PROPERTIES ('no_such_key')")
            .is_err()
    );
    ctx.execute_etl_sql(
        "ALTER TABLE lake.sales.pq_orders UNSET PROPERTIES IF EXISTS ('no_such_key')",
    )
    .unwrap();

    // External registered generic table refuses PURGE outside warehouse, while un-purged DROP
    // removes only the pointer and preserves the external file.
    let ext_purge_err = ctx
        .execute_etl_sql("DROP TABLE lake.sales.reg_pq PURGE")
        .unwrap_err();
    assert_eq!(ext_purge_err.code, ErrorCode::InvalidSql);
    assert!(ext_pq.exists());
    ctx.execute_etl_sql("DROP TABLE lake.sales.reg_pq").unwrap();
    assert!(ext_pq.exists());
    assert!(
        ctx.execute_etl_sql("SELECT * FROM lake.sales.reg_pq")
            .is_err()
    );

    // Internal warehouse generic table PURGE removes both pointer and dataset files.
    let pq_loaded = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
        warehouse.to_str().unwrap(),
        goose_io::credentials::StorageCredentials::default(),
    )
    .unwrap()
    .load_generic_table(&["sales".into()], "pq_orders")
    .unwrap()
    .expect("pq_orders generic pointer must exist");
    let pq_dir = goose_io::local_path_from_location(&pq_loaded.pointer.location).unwrap();
    assert!(
        pq_dir.exists(),
        "expected generic dataset dir at {}",
        pq_dir.display()
    );
    ctx.execute_etl_sql("DROP TABLE lake.sales.pq_orders PURGE")
        .unwrap();
    assert!(
        !warehouse
            .join("_catalog/tables/sales/pq_orders.json")
            .exists()
    );
    assert!(!pq_dir.exists());

    // Operator Override can drop a managed generic table.
    ctx.set_write_origin(WriteOriginWire::Override);
    ctx.execute_etl_sql("DROP TABLE lake.sales.gs_orders PURGE")
        .unwrap();
    assert!(
        !warehouse
            .join("_catalog/tables/sales/gs_orders.json")
            .exists()
    );
}

#[test]
fn optimize_format_neutral_capability_and_missing_errors_across_catalogs_mounts_views_and_tables() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("cas_wh");
    let dir_mount = dir.path().join("dir_mount");
    let ext = dir.path().join("ext");
    std::fs::create_dir_all(&warehouse).unwrap();
    std::fs::create_dir_all(&dir_mount).unwrap();
    std::fs::create_dir_all(&ext).unwrap();

    // Seed directory mount files (parquet, goose, csv, tsv, jsonl) + workspace `[tables]` files.
    let ws_pq = ext.join("ws_customers.parquet");
    let ws_jsonl = ext.join("ws_events.jsonl");
    let ws_goose = ext.join("ws_metrics.goose");
    {
        let mut seed = SessionContext::new();
        seed.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id) TO '{}' WITH (FORMAT PARQUET)",
            dir_mount.join("m_pq.parquet").display()
        ))
        .unwrap();
        seed.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id) TO '{}' WITH (FORMAT GOOSE)",
            dir_mount.join("m_gs.goose").display()
        ))
        .unwrap();
        seed.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id) TO '{}' WITH (FORMAT PARQUET)",
            ws_pq.display()
        ))
        .unwrap();
        seed.execute_etl_sql(&format!(
            "COPY (SELECT 1::BIGINT AS id) TO '{}' WITH (FORMAT GOOSE)",
            ws_goose.display()
        ))
        .unwrap();
    }
    std::fs::write(dir_mount.join("m_csv.csv"), "id\n1\n").unwrap();
    std::fs::write(dir_mount.join("m_tsv.tsv"), "id\n1\n").unwrap();
    std::fs::write(dir_mount.join("m_jsonl.jsonl"), "{\"id\":1}\n").unwrap();
    std::fs::write(&ws_jsonl, "{\"id\":1}\n").unwrap();

    let ws_toml = format!(
        r#"version = 1
[defaults]
catalog = "lake.core"

[catalogs.lake]
type = "cas"
uri = "{}"
read_only = false

[catalogs.files]
type = "directory"
uri = "{}"
read_only = false

[tables.ws_pq]
uri = "{}"
format = "parquet"

[tables.ws_jsonl]
uri = "{}"
format = "jsonl"

[tables.ws_goose]
uri = "{}"
format = "goose"

[views.ws_view]
sql = "SELECT id FROM ws_pq"
"#,
        warehouse.to_string_lossy().replace('\\', "/"),
        dir_mount.to_string_lossy().replace('\\', "/"),
        ws_pq.to_string_lossy().replace('\\', "/"),
        ws_jsonl.to_string_lossy().replace('\\', "/"),
        ws_goose.to_string_lossy().replace('\\', "/"),
    );

    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(&ws_toml, TrustPosture::TrustedHost)
        .unwrap();

    // Create CAS catalog tables (Iceberg, Goose, Parquet, CSV, JSONL), CAS catalog view, temp
    // table, temp view, and registered sample source.
    ctx.execute_etl_sql("CREATE TABLE lake.core.ice_events (id BIGINT); INSERT INTO lake.core.ice_events VALUES (1); INSERT INTO lake.core.ice_events VALUES (2)").unwrap();
    ctx.execute_etl_sql("CREATE TABLE lake.core.gs_events USING goose AS SELECT 1::BIGINT AS id")
        .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.core.pq_customers USING parquet AS SELECT 1::BIGINT AS id",
    )
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.core.csv_logs USING csv LOCATION '{}'",
        dir_mount.join("m_csv.csv").display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "REGISTER TABLE lake.core.jsonl_logs USING jsonl LOCATION '{}'",
        dir_mount.join("m_jsonl.jsonl").display()
    ))
    .unwrap();
    ctx.execute_etl_sql("CREATE VIEW lake.core.v_events AS SELECT id FROM lake.core.ice_events")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP TABLE tmp_items AS SELECT 1::BIGINT AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW tmp_view AS SELECT 1::BIGINT AS id")
        .unwrap();
    let sample_src = goose_sample::SampleMountSpec::for_dataset(
        goose_sample::SampleDataset::parse("tpch").unwrap(),
    )
    .open("reg_sample", "region")
    .unwrap();
    ctx.register_table("reg_sample", std::sync::Arc::new(sample_src));

    // 1. Positive control: Iceberg table in `type = "cas"` catalog compacts cleanly.
    ctx.execute_etl_sql("OPTIMIZE TABLE lake.core.ice_events WITH (DATA, FORCE)")
        .unwrap();

    // 2. Non-compactable formats across CAS catalog, directory mount, workspace `[tables]`, memory,
    //    and sample return `ErrorCode::InvalidSql` with format-neutral capability message.
    for (target, expected_fmt) in [
        ("lake.core.gs_events", "goose"),
        ("gs_events", "goose"),
        ("lake.core.pq_customers", "parquet"),
        ("lake.core.csv_logs", "csv"),
        ("lake.core.jsonl_logs", "jsonl"),
        ("files.m_pq", "parquet"),
        ("files.m_gs", "goose"),
        ("files.m_csv", "csv"),
        ("files.m_tsv", "tsv"),
        ("files.m_jsonl", "jsonl"),
        ("ws_pq", "parquet"),
        ("ws_jsonl", "jsonl"),
        ("ws_goose", "goose"),
        ("tmp_items", "memory"),
        ("reg_sample", "sample"),
    ] {
        for verb in ["OPTIMIZE TABLE", "OPTIMIZE"] {
            let err = ctx
                .execute_etl_sql(&format!("{verb} {target}"))
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidSql, "{verb} {target}: {err}");
            assert_eq!(
                err.message,
                format!("Table '{target}' (format '{expected_fmt}') does not support OPTIMIZE"),
                "{verb} {target}"
            );
        }
    }

    // 3. Views (CAS catalog view, temp view, workspace `[views]`, system view) return `View
    //    '<name>' does not support OPTIMIZE`.
    for view_target in [
        "lake.core.v_events",
        "v_events",
        "tmp_view",
        "ws_view",
        "system.tables",
    ] {
        let err = ctx
            .execute_etl_sql(&format!("OPTIMIZE TABLE {view_target}"))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::InvalidSql, "{view_target}: {err}");
        assert_eq!(
            err.message,
            format!("View '{view_target}' does not support OPTIMIZE")
        );
    }

    // 4. Missing tables return format-neutral `Table '<target>' not found` (`TableNotFound`) with
    //    zero "Iceberg" bias.
    for missing in [
        "lake.core.missing_tbl",
        "missing_in_default",
        "files.no_such_file",
        "unattached.ns.parquet",
    ] {
        let err = ctx
            .execute_etl_sql(&format!("OPTIMIZE TABLE {missing}"))
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::TableNotFound, "{missing}: {err}");
        assert_eq!(err.message, format!("Table '{missing}' not found"));
        assert!(!err.message.contains("Iceberg"));
    }
}
