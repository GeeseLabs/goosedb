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

use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

use crate::WorkspaceTestExt;
use crate::prelude::*;
use crate::sql_fixture::SqlFixture;

#[test]
fn read_only_local_mount_rejects_optimize_by_location() {
    let root = std::env::temp_dir().join(format!("goose-read-only-{}", goose_io::new_run_id()));
    let table = root.join("ref").join("events");
    let mut writer = SessionContext::new();
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT) LOCATION '{}'; INSERT INTO events VALUES (1); INSERT INTO events VALUES (2)",
            table.display()
        ))
        .unwrap();
    let metadata = || {
        let mut names = std::fs::read_dir(table.join("metadata"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let before = metadata();
    let optimize = format!("OPTIMIZE TABLE '{}'", table.display());

    let mut reader = SessionContext::new();
    reader
        .edit_workspace(&format!(
            r#"[catalogs.reference]
type="directory"
uri="{}"
read_only=true"#,
            root.join("ref").to_string_lossy().replace('\\', "\\\\")
        ))
        .unwrap();
    let error = reader.execute_etl_sql(&optimize).unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidSql, "{error}");
    assert_eq!(metadata(), before);

    // The same statement succeeds without the read-only mount.
    writer.execute_etl_sql(&optimize).unwrap();
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn iceberg_sql_create_insert_ctas_and_optimize_with_goose_data_files() {
    let root = std::env::temp_dir().join(format!("goose-iceberg-goose-{}", goose_io::new_run_id()));
    let empty_tbl = root.join("events");
    let ctas_tbl = root.join("events_ctas");
    let mut session = SessionContext::new();
    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT, label VARCHAR) USING ICEBERG LOCATION '{}' WITH (\"write.format.default\" = 'goose', encoding.id = 'for', encoding.label = 'dictionary');
             INSERT INTO events VALUES (1, 'alpha'), (2, 'beta');
             INSERT INTO events VALUES (3, 'gamma');",
            empty_tbl.display()
        ))
        .unwrap();

    fn count_data_files(dir: &std::path::Path) -> (usize, usize) {
        let mut goose_cnt = 0usize;
        let mut parquet_cnt = 0usize;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                let (g, p) = count_data_files(&path);
                goose_cnt += g;
                parquet_cnt += p;
            } else {
                let name = path.file_name().unwrap().to_string_lossy();
                if name.ends_with(".goose") {
                    goose_cnt += 1;
                } else if name.ends_with(".parquet") {
                    parquet_cnt += 1;
                }
            }
        }
        (goose_cnt, parquet_cnt)
    }
    let goose_files = |dir: &std::path::Path| count_data_files(&dir.join("data"));

    let (g0, p0) = goose_files(&empty_tbl);
    assert!(
        g0 >= 2,
        "expected >= 2 .goose files before optimize, got {g0}"
    );
    assert_eq!(p0, 0, "expected 0 .parquet files, got {p0}");

    session
        .execute_etl_sql(&format!("OPTIMIZE TABLE '{}'", empty_tbl.display()))
        .unwrap();

    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events_ctas USING ICEBERG LOCATION '{}' WITH (DATA_FORMAT = 'goose') AS SELECT id, label FROM events WHERE id >= 2",
            ctas_tbl.display()
        ))
        .unwrap();
    let (g1, p1) = goose_files(&ctas_tbl);
    assert_eq!((g1, p1), (1, 0));

    assert_eq!(
        crate::query_rows(&session, "SELECT id, label FROM events_ctas ORDER BY id"),
        [
            [ScalarValue::Int64(2), ScalarValue::Utf8("beta".into())],
            [ScalarValue::Int64(3), ScalarValue::Utf8("gamma".into())],
        ]
    );

    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn csv_sql_options_preserve_codes_and_pad_short_rows() {
    let path = std::env::temp_dir().join(format!("{}.csv", goose_io::new_run_id()));
    std::fs::write(&path, b"code,label\n001,\"a\\\"b\"\n002\n").unwrap();
    let sql = format!(
        r"SELECT code, label FROM read_csv('{}', header=true, all_varchar=true, sample_size=1, escape='\\', null_padding=true) ORDER BY code",
        path.display()
    );
    let ctx = SessionContext::new();
    let batches = ctx.fixture_query(&sql).unwrap().collect().unwrap();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect();
    assert_eq!(
        rows,
        [
            vec![
                ScalarValue::Utf8("001".into()),
                ScalarValue::Utf8("a\"b".into())
            ],
            vec![
                ScalarValue::Utf8("002".into()),
                ScalarValue::Null(goose_ir::DataType::Utf8)
            ],
        ]
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn read_only_mount_rejects_named_ddl_and_sink_at_unrelated_locations() {
    let mut session = SessionContext::new();
    session
        .apply_workspace_text(
            r#"[catalogs.mounted]
type="directory"
uri="/unused/catalog"
read_only=true"#,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("elsewhere");
    for sql in [
        format!(
            "CREATE TABLE mounted.events (id BIGINT) LOCATION '{}'",
            target.display()
        ),
        format!(
            "CREATE TABLE mounted.events LOCATION '{}' AS SELECT 1 AS id",
            target.display()
        ),
    ] {
        let error = session.execute_etl_sql(&sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::AccessDenied, "{sql}: {error}");
        assert!(
            error
                .message
                .contains("Cannot write into read-only catalog 'mounted'"),
            "{sql}: {error}"
        );
        assert!(!target.exists());
    }
    session
        .execute_etl_sql("CREATE TEMP TABLE mounted.events AS SELECT 1::BIGINT AS id")
        .unwrap();
    assert_eq!(
        crate::query_rows(&session, "SELECT id FROM mounted.events"),
        [[ScalarValue::Int64(1)]]
    );
}

#[test]
fn read_only_remote_mount_rejects_every_spelling_of_its_locations() {
    let mut session = SessionContext::new();
    session
        .apply_workspace_text(
            r#"[catalogs.archive]
type="directory"
uri="s3://corp/ro"
read_only=true"#,
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    for location in [
        "s3://corp/ro",
        "s3://corp/ro/x.parquet",
        "s3a://corp/ro/x.parquet",
        "s3n://corp/ro/x.parquet",
        "S3://corp/ro/x.parquet",
        "s3://corp//ro/x.parquet",
        "s3://corp/r%6F/x.parquet",
    ] {
        let error = session
            .execute_etl_sql(&format!(
                "COPY (SELECT 1 AS a) TO '{location}' WITH (FORMAT PARQUET)"
            ))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{location}: {error}");
        assert!(
            error.message.contains("read-only mount"),
            "{location}: {error}"
        );
    }
    for location in ["s3://corp/rw/x.parquet", "s3://corp/ro-sibling/x.parquet"] {
        // Validate a real COPY without sending a write to the remote location.
        let sql = format!("COPY (SELECT 1 AS a) TO '{location}' WITH (FORMAT PARQUET)");
        let statement = goose_sql::sql_to_plan(&sql, &session).unwrap();
        session.validate_statement_location(&statement).unwrap();
    }
}

#[test]
fn describe_query_inspects_schema_without_executing_and_works_read_only() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql(
        "CREATE TEMP TABLE items (id BIGINT NOT NULL, price DECIMAL(10, 2), label VARCHAR);
         INSERT INTO items VALUES (1, 12.50, 'a'), (2, 25.00, 'b');",
    )
    .unwrap();
    ctx.set_read_only(true);

    // CAST('not_a_num' AS BIGINT) would fail at runtime if executed, proving zero-execution.
    for sql in [
        "DESCRIBE SELECT id, CAST('not_a_num' AS BIGINT) AS boom, label FROM items WHERE 1 % 0 = 1",
        "DESC (SELECT id, CAST('not_a_num' AS BIGINT) AS boom, label FROM items WHERE 1 % 0 = 1)",
        "DESCRIBE WITH cte AS (SELECT id, CAST('not_a_num' AS BIGINT) AS boom, label FROM items) SELECT id, boom, label FROM cte",
        "DESCRIBE FROM items SELECT id, CAST('not_a_num' AS BIGINT) AS boom, label",
    ] {
        let rows = crate::query_rows(&ctx, sql);
        assert_eq!(
            rows,
            vec![
                vec![
                    ScalarValue::Utf8("id".into()),
                    ScalarValue::Utf8("BIGINT".into()),
                    ScalarValue::Boolean(false),
                    ScalarValue::Boolean(false),
                ],
                vec![
                    ScalarValue::Utf8("boom".into()),
                    ScalarValue::Utf8("BIGINT".into()),
                    ScalarValue::Boolean(false),
                    ScalarValue::Boolean(false),
                ],
                vec![
                    ScalarValue::Utf8("label".into()),
                    ScalarValue::Utf8("VARCHAR".into()),
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                ],
            ],
            "{sql}"
        );
    }
}

#[test]
fn truncate_table_preserves_metadata_across_backends_and_enforces_governance() {
    use goose_lakehouse::governance::WriteOriginWire;
    use goose_lakehouse::iceberg::metadata::IcebergTableMetadata;
    use goose_lakehouse::workspace::TrustPosture;

    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("cas_wh");
    let ro_warehouse = dir.path().join("ro_wh");
    let dir_mount = dir.path().join("dir_mount");
    std::fs::create_dir_all(&warehouse).unwrap();
    std::fs::create_dir_all(&ro_warehouse).unwrap();
    std::fs::create_dir_all(&dir_mount).unwrap();

    // Seed a table inside the read-only catalog before mounting it read-only.
    let mut seed = SessionContext::new();
    seed.apply_workspace_text(
        &format!(
            r#"[catalogs.ro_cat]
type = "cas"
uri = "{}"
read_only = false"#,
            ro_warehouse.to_string_lossy().replace('\\', "/")
        ),
        TrustPosture::TrustedHost,
    )
    .unwrap();
    seed.execute_etl_sql("CREATE TABLE ro_cat.default.frozen AS SELECT 1::BIGINT AS id")
        .unwrap();

    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(
        &format!(
            r#"[catalogs.lake]
type = "cas"
uri = "{}"
read_only = false

[catalogs.ro_cat]
type = "cas"
uri = "{}"
read_only = true

[catalogs.local_dir]
type = "directory"
uri = "{}"
read_only = false"#,
            warehouse.to_string_lossy().replace('\\', "/"),
            ro_warehouse.to_string_lossy().replace('\\', "/"),
            dir_mount.to_string_lossy().replace('\\', "/"),
        ),
        TrustPosture::TrustedHost,
    )
    .unwrap();

    // 1. Standalone Iceberg table: preserves exact schema/field IDs, properties, and partition
    //    spec.
    let ice_loc = dir.path().join("standalone_ice");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE standalone_ice (id BIGINT NOT NULL, bucket_key BIGINT, label VARCHAR) \
         USING ICEBERG PARTITION BY (bucket(4, bucket_key)) LOCATION '{}' \
         WITH ('tier' = 'gold', 'owner' = 'analytics');
         INSERT INTO standalone_ice VALUES (1, 10, 'a'), (2, 20, 'b');",
        ice_loc.display()
    ))
    .unwrap();
    let meta_before = IcebergTableMetadata::load_from_table_dir(&ice_loc).unwrap();
    let snap_before = meta_before.current_snapshot_id.unwrap();

    ctx.execute_etl_sql("TRUNCATE TABLE standalone_ice")
        .unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM standalone_ice"),
        vec![vec![ScalarValue::Int64(0)]]
    );
    let meta_after = IcebergTableMetadata::load_from_table_dir(&ice_loc).unwrap();
    assert_ne!(meta_after.current_snapshot_id, Some(snap_before));
    assert_eq!(meta_after.current_schema_id, meta_before.current_schema_id);
    assert_eq!(meta_after.schemas, meta_before.schemas);
    assert_eq!(meta_after.default_spec_id, meta_before.default_spec_id);
    assert_eq!(meta_after.partition_specs, meta_before.partition_specs);
    assert_eq!(
        meta_after.extra.get("default-sort-order-id"),
        meta_before.extra.get("default-sort-order-id")
    );
    assert_eq!(
        meta_after.extra.get("sort-orders"),
        meta_before.extra.get("sort-orders")
    );
    assert_eq!(meta_after.properties, meta_before.properties);
    assert_eq!(
        meta_after.properties.get("tier").map(String::as_str),
        Some("gold")
    );
    // Prior snapshot remains intact for time-travel.
    assert_eq!(
        crate::query_rows(
            &ctx,
            &format!("SELECT COUNT(*) FROM standalone_ice AT (VERSION => {snap_before})")
        ),
        vec![vec![ScalarValue::Int64(2)]]
    );
    // Subsequent INSERT works seamlessly on the truncated table.
    ctx.execute_etl_sql("INSERT INTO standalone_ice VALUES (3, 30, 'c')")
        .unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT id, label FROM standalone_ice"),
        vec![vec![ScalarValue::Int64(3), ScalarValue::Utf8("c".into())]]
    );

    // 2. Standalone `.goose` table (directory + single-file) and directory-mounted `.goose` table.
    let goose_loc = dir.path().join("standalone_gs");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE standalone_gs (id BIGINT NOT NULL, tag VARCHAR) USING GOOSE LOCATION '{}';
         INSERT INTO standalone_gs VALUES (1, 'x'), (2, 'y');",
        goose_loc.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("TRUNCATE TABLE standalone_gs").unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM standalone_gs"),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert_eq!(
        crate::query_rows(&ctx, "DESCRIBE standalone_gs"),
        vec![
            vec![
                ScalarValue::Utf8("id".into()),
                ScalarValue::Utf8("BIGINT".into()),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(false),
            ],
            vec![
                ScalarValue::Utf8("tag".into()),
                ScalarValue::Utf8("VARCHAR".into()),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
            ],
        ]
    );
    ctx.execute_etl_sql("INSERT INTO standalone_gs VALUES (9, 'z')")
        .unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT id, tag FROM standalone_gs"),
        vec![vec![ScalarValue::Int64(9), ScalarValue::Utf8("z".into())]]
    );

    let single_goose = dir.path().join("single.goose");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE single_gs USING GOOSE LOCATION '{}' AS SELECT 1::BIGINT AS id, 's'::VARCHAR AS tag",
        single_goose.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("TRUNCATE TABLE single_gs").unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM single_gs"),
        vec![vec![ScalarValue::Int64(0)]]
    );

    ctx.execute_etl_sql(
        "CREATE TABLE local_dir.mounted_gs USING GOOSE AS SELECT 1::BIGINT AS id, 'm'::VARCHAR AS tag",
    )
    .unwrap();
    ctx.execute_etl_sql("TRUNCATE TABLE local_dir.mounted_gs")
        .unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM local_dir.mounted_gs"),
        vec![vec![ScalarValue::Int64(0)]]
    );

    // 3. S3-CAS catalog Iceberg + `.goose` tables with WriteOrigin governance (`goose.managed_by`).
    ctx.set_write_origin(WriteOriginWire::Managed("pipeline_a".into()));
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.managed_ice (id BIGINT, p VARCHAR) \
         PARTITION BY (p) WITH ('tier' = 'platinum');
         INSERT INTO lake.sales.managed_ice VALUES (1, 'us'), (2, 'eu');",
    )
    .unwrap();
    ctx.execute_etl_sql(
        "CREATE TABLE lake.sales.managed_gs USING GOOSE WITH ('tier' = 'silver') \
         AS SELECT 1::BIGINT AS id, 'g'::VARCHAR AS tag",
    )
    .unwrap();

    // Adhoc and mismatched Managed writers are denied before mutating data.
    for origin in [
        WriteOriginWire::Adhoc,
        WriteOriginWire::Managed("pipeline_b".into()),
    ] {
        ctx.set_write_origin(origin);
        for tbl in ["lake.sales.managed_ice", "lake.sales.managed_gs"] {
            let err = ctx
                .execute_etl_sql(&format!("TRUNCATE TABLE {tbl}"))
                .unwrap_err();
            assert_eq!(err.code, ErrorCode::AccessDenied, "{tbl}: {err}");
        }
    }
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM lake.sales.managed_ice"),
        vec![vec![ScalarValue::Int64(2)]]
    );
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM lake.sales.managed_gs"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // Matching Managed writer succeeds and preserves properties and partitions.
    ctx.set_write_origin(WriteOriginWire::Managed("pipeline_a".into()));
    ctx.execute_etl_sql("TRUNCATE TABLE lake.sales.managed_ice")
        .unwrap();
    ctx.execute_etl_sql("TRUNCATE TABLE lake.sales.managed_gs")
        .unwrap();
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM lake.sales.managed_ice"),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert_eq!(
        crate::query_rows(&ctx, "SELECT COUNT(*) FROM lake.sales.managed_gs"),
        vec![vec![ScalarValue::Int64(0)]]
    );
    assert_eq!(
        crate::query_rows(&ctx, "DESCRIBE lake.sales.managed_ice"),
        vec![
            vec![
                ScalarValue::Utf8("id".into()),
                ScalarValue::Utf8("BIGINT".into()),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(false),
            ],
            vec![
                ScalarValue::Utf8("p".into()),
                ScalarValue::Utf8("VARCHAR".into()),
                ScalarValue::Boolean(true),
                ScalarValue::Boolean(true),
            ],
        ]
    );
    let ice_props = crate::query_rows(&ctx, "SHOW PROPERTIES FROM lake.sales.managed_ice");
    assert!(ice_props.contains(&vec![
        ScalarValue::Utf8("tier".into()),
        ScalarValue::Utf8("platinum".into()),
    ]));
    assert!(ice_props.contains(&vec![
        ScalarValue::Utf8("goose.managed_by".into()),
        ScalarValue::Utf8("pipeline_a".into()),
    ]));
    let gs_props = crate::query_rows(&ctx, "SHOW PROPERTIES FROM lake.sales.managed_gs");
    assert!(gs_props.contains(&vec![
        ScalarValue::Utf8("tier".into()),
        ScalarValue::Utf8("silver".into()),
    ]));
    assert!(gs_props.contains(&vec![
        ScalarValue::Utf8("goose.managed_by".into()),
        ScalarValue::Utf8("pipeline_a".into()),
    ]));
    ctx.set_write_origin(WriteOriginWire::Adhoc);

    // 4. Read-only catalog and read-only session posture enforcement + Parquet rejection.
    let err = ctx
        .execute_etl_sql("TRUNCATE TABLE ro_cat.default.frozen")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    ctx.execute_etl_sql("CREATE TABLE lake.sales.pq_tbl USING PARQUET AS SELECT 1::BIGINT AS id")
        .unwrap();
    let err = ctx
        .execute_etl_sql("TRUNCATE TABLE lake.sales.pq_tbl")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql, "{err}");

    ctx.execute_etl_sql("CREATE TEMP TABLE mem_t AS SELECT 1::BIGINT AS id")
        .unwrap();
    ctx.set_read_only(true);
    let err = ctx.execute_etl_sql("TRUNCATE TABLE mem_t").unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");
}
