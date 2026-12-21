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

use goose_dataframe::SessionContext;
use goose_ir::ScalarValue;

use crate::WorkspaceTestExt;
use crate::prelude::SqlOutput;
use crate::sql_fixture::SqlFixture;

fn write_zigzag(out: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let mut b = (n & 0x7F) as u8;
        n >>= 7;
        if n != 0 {
            b |= 0x80;
        }
        out.push(b);
        if n == 0 {
            break;
        }
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    write_zigzag(out, s.len() as i64);
    out.extend_from_slice(s.as_bytes());
}

fn build_sample_avro(rows: &[(i64, &str)]) -> Vec<u8> {
    let schema = r#"{"type":"record","name":"item","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#;
    let sync = *b"goosedb-avro-ocf";
    let mut raw = Vec::new();
    for (id, name) in rows {
        write_zigzag(&mut raw, *id);
        write_str(&mut raw, name);
    }
    let mut out = Vec::new();
    out.extend_from_slice(b"Obj\x01");
    write_zigzag(&mut out, 2);
    write_str(&mut out, "avro.schema");
    write_str(&mut out, schema);
    write_str(&mut out, "avro.codec");
    write_str(&mut out, "null");
    write_zigzag(&mut out, 0);
    out.extend_from_slice(&sync);
    write_zigzag(&mut out, rows.len() as i64);
    write_zigzag(&mut out, raw.len() as i64);
    out.extend_from_slice(&raw);
    out.extend_from_slice(&sync);
    out
}

fn query_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.fixture_output(sql).unwrap() else {
        panic!("expected rows for: {sql}");
    };
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows {
            out.push(b.get_row(r));
        }
    }
    out
}

#[test]
fn read_avro_and_symmetric_copy_from_support_all_builtin_formats() {
    let dir = tempfile::tempdir().unwrap();
    let avro_path = dir.path().join("items.avro");
    let csv_path = dir.path().join("items.csv");
    let tsv_path = dir.path().join("items.tsv");
    let jsonl_path = dir.path().join("items.jsonl");
    let pq_path = dir.path().join("items.parquet");
    let goose_path = dir.path().join("items.goose");
    let target_loc = dir.path().join("target_table");

    std::fs::write(
        &avro_path,
        build_sample_avro(&[(1, "avro_a"), (2, "avro_b")]),
    )
    .unwrap();
    std::fs::write(&csv_path, "id|name\n3|csv_c\n4|csv_d\n").unwrap();
    std::fs::write(&tsv_path, "id\tname\n5\ttsv_e\n").unwrap();
    std::fs::write(&jsonl_path, "{\"id\":6,\"name\":\"json_f\"}\n").unwrap();

    let mut ctx = SessionContext::new();

    // 1. Direct read_avro() and filename option
    let avro_rows = query_rows(
        &ctx,
        &format!(
            "SELECT id, name FROM read_avro('{}') ORDER BY id",
            avro_path.display()
        ),
    );
    assert_eq!(
        avro_rows,
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("avro_a".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("avro_b".into())],
        ]
    );
    let with_filename = query_rows(
        &ctx,
        &format!(
            "SELECT filename FROM read_avro('{}', filename = true) LIMIT 1",
            avro_path.display()
        ),
    );
    assert!(matches!(
        &with_filename[0][0],
        ScalarValue::Utf8(s) if s.ends_with("items.avro")
    ));

    // 2. read_csv canonical delimiter accepted; legacy delim/sep rejected
    let csv_rows = query_rows(
        &ctx,
        &format!(
            "SELECT id, name FROM read_csv('{}', delimiter = '|', header = true) ORDER BY id",
            csv_path.display()
        ),
    );
    assert_eq!(csv_rows.len(), 2);
    for legacy in [
        format!(
            "SELECT * FROM read_csv('{}', delim = '|')",
            csv_path.display()
        ),
        format!(
            "SELECT * FROM read_csv('{}', sep = '|')",
            csv_path.display()
        ),
    ] {
        assert!(ctx.fixture_output(&legacy).is_err(), "{legacy}");
    }

    // 3. Produce Parquet and Goose inputs via COPY TO
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 7::BIGINT AS id, 'pq_g' AS name) TO '{}' (FORMAT PARQUET, OVERWRITE TRUE)",
        pq_path.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 8::BIGINT AS id, 'goose_h' AS name) TO '{}' (FORMAT GOOSE, OVERWRITE TRUE)",
        goose_path.display()
    ))
    .unwrap();

    // 4. Create Iceberg target table and COPY FROM all 6 built-in formats
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE items (id BIGINT, name VARCHAR) USING ICEBERG LOCATION '{}' WITH (format_version = 3, max_file_size = '16MiB', row_group_size = '1MiB', row_group_rows = 4096)",
        target_loc.display()
    ))
    .unwrap();

    ctx.execute_etl_sql(&format!("COPY items FROM '{}'", avro_path.display()))
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY items FROM '{}' WITH (DELIMITER '|', HEADER TRUE)",
        csv_path.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY items FROM '{}' WITH (HEADER TRUE)",
        tsv_path.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!("COPY items FROM '{}'", jsonl_path.display()))
        .unwrap();
    ctx.execute_etl_sql(&format!("COPY items FROM '{}'", pq_path.display()))
        .unwrap();
    ctx.execute_etl_sql(&format!("COPY items FROM '{}'", goose_path.display()))
        .unwrap();

    let all_ids = query_rows(&ctx, "SELECT id FROM items ORDER BY id");
    assert_eq!(
        all_ids,
        (1..=8)
            .map(|i| vec![ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    );

    // 5. COPY FROM with OVERWRITE = TRUE replaces existing rows
    ctx.execute_etl_sql(&format!(
        "COPY items FROM '{}' WITH (OVERWRITE = TRUE)",
        avro_path.display()
    ))
    .unwrap();
    let replaced_ids = query_rows(&ctx, "SELECT id FROM items ORDER BY id");
    assert_eq!(
        replaced_ids,
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(2)]]
    );

    // 6. OPTIMIZE with canonical BSize64/DurationSpec options works; legacy *_mb / *_secs rejected
    ctx.execute_etl_sql(
        "OPTIMIZE TABLE items (DATA = TRUE, EXPIRE_SNAPSHOTS = TRUE, TARGET_FILE_SIZE = '16MiB', MIN_FILE_SIZE = '1MiB', RETAIN_LAST = 1, OLDER_THAN = '0s')",
    )
    .unwrap();
    for legacy in [
        "OPTIMIZE TABLE items (TARGET_FILE_SIZE_MB = 16)",
        "OPTIMIZE TABLE items (MIN_FILE_SIZE_MB = 1)",
        "OPTIMIZE TABLE items (EXPIRE_SNAPSHOTS = TRUE, OLDER_THAN_SECS = 0)",
    ] {
        assert!(ctx.execute_etl_sql(legacy).is_err(), "{legacy}");
    }
}

#[test]
fn show_tables_and_views_keep_stable_schema_across_mount_states() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE local_t AS SELECT 1 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW local_v AS SELECT id FROM local_t")
        .unwrap();

    // Unmounted session: describe_statement_schema matches execution schema for both SHOW TABLES &
    // SHOW VIEWS.
    for (sql, expected_cols) in [
        ("SHOW TABLES", ["table_name", "schema_name"]),
        ("SHOW VIEWS", ["view_name", "schema_name"]),
    ] {
        let stmt = goose_sql::sql_to_plan(sql, &ctx).unwrap();
        let described = ctx.describe_statement_schema(&stmt).unwrap();
        let SqlOutput::Rows { schema, .. } = ctx.fixture_output(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        let desc_names: Vec<&str> = described.fields.iter().map(|f| f.name.as_str()).collect();
        let exec_names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(desc_names, expected_cols, "unmounted describe {sql}");
        assert_eq!(exec_names, expected_cols, "unmounted exec {sql}");
    }
    assert_eq!(
        query_rows(&ctx, "SHOW TABLES"),
        vec![
            vec![
                ScalarValue::Utf8("local_t".into()),
                ScalarValue::Utf8("default".into()),
            ],
            vec![
                ScalarValue::Utf8("local_v".into()),
                ScalarValue::Utf8("default".into()),
            ],
        ]
    );
    assert_eq!(
        query_rows(&ctx, "SHOW VIEWS"),
        vec![vec![
            ScalarValue::Utf8("local_v".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );

    assert_eq!(
        query_rows(&ctx, "SHOW SCHEMAS FROM memory"),
        vec![vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );
    assert_eq!(
        query_rows(&ctx, "SHOW TABLES FROM memory"),
        vec![
            vec![
                ScalarValue::Utf8("local_t".into()),
                ScalarValue::Utf8("default".into()),
            ],
            vec![
                ScalarValue::Utf8("local_v".into()),
                ScalarValue::Utf8("default".into()),
            ],
        ]
    );
    assert_eq!(
        query_rows(&ctx, "SHOW VIEWS FROM memory"),
        vec![vec![
            ScalarValue::Utf8("local_v".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM memory.default.local_v"),
        vec![vec![ScalarValue::Int64(1)]]
    );
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM default.local_v"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // SHOW CATALOGS includes built-in "memory" catalog with is_default = true when unmounted.
    let unmounted_catalogs = query_rows(&ctx, "SHOW CATALOGS");
    assert!(
        unmounted_catalogs.contains(&vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("memory://".into()),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(true),
        ]),
        "expected built-in memory catalog in {unmounted_catalogs:?}"
    );

    // describe_statement_schema("EXPLAIN ...") matches execution column name "plan".
    let explain_stmt = goose_sql::sql_to_plan("EXPLAIN SELECT 1", &ctx).unwrap();
    let explain_desc = ctx.describe_statement_schema(&explain_stmt).unwrap();
    assert_eq!(
        explain_desc
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>(),
        vec!["plan"]
    );

    // Directory mount root schema returns "default" (never "main").
    let dir_mount = tempfile::tempdir().unwrap();
    std::fs::write(dir_mount.path().join("items.csv"), "id\n1\n").unwrap();

    // Mounted default Iceberg catalog: exact same column count and names.
    let workspace = format!(
        r#"[defaults]
catalog = "lake.analytics"
[catalogs.lake]
type = "iceberg"
uri = "{}"
read_only = false
[catalogs.files]
type = "directory"
uri = "{}"
read_only = true"#,
        dir.path().to_string_lossy().replace('\\', "\\\\"),
        dir_mount.path().to_string_lossy().replace('\\', "\\\\")
    );
    ctx.edit_workspace(&workspace).unwrap();
    ctx.execute_etl_sql("CREATE TABLE orders AS SELECT 1 AS id")
        .unwrap();
    ctx.execute_etl_sql("CREATE VIEW orders_v AS SELECT id FROM orders")
        .unwrap();

    for (sql, expected_cols) in [
        ("SHOW TABLES", ["table_name", "schema_name"]),
        (
            "SHOW TABLES FROM lake.analytics",
            ["table_name", "schema_name"],
        ),
        ("SHOW TABLES FROM files", ["table_name", "schema_name"]),
        ("SHOW VIEWS", ["view_name", "schema_name"]),
        (
            "SHOW VIEWS FROM lake.analytics",
            ["view_name", "schema_name"],
        ),
        ("SHOW SCHEMAS", ["catalog_name", "schema_name"]),
        ("SHOW SCHEMAS FROM sample", ["catalog_name", "schema_name"]),
        ("SHOW SCHEMAS FROM memory", ["catalog_name", "schema_name"]),
    ] {
        let stmt = goose_sql::sql_to_plan(sql, &ctx).unwrap();
        let described = ctx.describe_statement_schema(&stmt).unwrap();
        let SqlOutput::Rows { schema, .. } = ctx.fixture_output(sql).unwrap() else {
            panic!("expected rows for {sql}");
        };
        let desc_names: Vec<&str> = described.fields.iter().map(|f| f.name.as_str()).collect();
        let exec_names: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(desc_names, expected_cols, "mounted describe {sql}");
        assert_eq!(exec_names, expected_cols, "mounted exec {sql}");
    }
    assert_eq!(
        query_rows(&ctx, "SHOW TABLES FROM files"),
        vec![vec![
            ScalarValue::Utf8("items".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );
    // Directory mount "default" schema maps to mount root when no physical default/ subdir exists.
    assert_eq!(
        query_rows(&ctx, "SHOW TABLES FROM files.default"),
        vec![vec![
            ScalarValue::Utf8("items".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM files.default.items"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // Qualified memory.default.<tbl>/<view> works even while mounted on another catalog.
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM memory.default.local_t"),
        vec![vec![ScalarValue::Int64(1)]]
    );
    ctx.execute_etl_sql(
        "CREATE TEMP VIEW local_v_mounted AS SELECT id FROM memory.default.local_t",
    )
    .unwrap();
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM memory.default.local_v_mounted"),
        vec![vec![ScalarValue::Int64(1)]]
    );

    // USE memory / memory.default succeed; USE memory.<unknown> fails; SHOW SCHEMAS FROM MEMORY is
    // case-insensitive.
    assert_eq!(
        query_rows(&ctx, "USE memory.default"),
        vec![vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );
    assert!(ctx.execute_etl_sql("USE memory.bogus").is_err());
    assert_eq!(
        query_rows(&ctx, "SHOW SCHEMAS FROM MEMORY"),
        vec![vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("default".into()),
        ]]
    );

    // Mounted DDL tables must not leak into SHOW TABLES FROM memory or unmounted SHOW TABLES.
    let rw_dir = tempfile::tempdir().unwrap();
    let rw_ws = format!(
        r#"[catalogs.rwfiles]
type = "directory"
uri = "{}"
read_only = false"#,
        rw_dir.path().to_string_lossy().replace('\\', "\\\\")
    );
    ctx.edit_workspace(&rw_ws).unwrap();
    ctx.execute_etl_sql("CREATE TABLE rwfiles.events USING GOOSE AS SELECT 7 AS id")
        .unwrap();
    let mem_tables = query_rows(&ctx, "SHOW TABLES FROM memory");
    assert!(
        !mem_tables
            .iter()
            .any(|row| row[0] == ScalarValue::Utf8("rwfiles.events".into())),
        "mounted table leaked into memory catalog: {mem_tables:?}"
    );
    let default_tables = query_rows(&ctx, "SHOW TABLES");
    assert!(
        !default_tables
            .iter()
            .any(|row| row[0] == ScalarValue::Utf8("rwfiles.events".into())),
        "mounted table leaked into unmounted SHOW TABLES: {default_tables:?}"
    );
    assert_eq!(
        query_rows(&ctx, "SELECT id FROM rwfiles.default.events"),
        vec![vec![ScalarValue::Int64(7)]]
    );

    // Re-apply lake workspace to verify memory catalog has is_default = false when mounted.
    ctx.edit_workspace(&workspace).unwrap();
    let mounted_catalogs = query_rows(&ctx, "SHOW CATALOGS");
    assert!(
        mounted_catalogs.contains(&vec![
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("memory".into()),
            ScalarValue::Utf8("memory://".into()),
            ScalarValue::Boolean(false),
            ScalarValue::Boolean(false),
        ]),
        "expected memory catalog with is_default=false in {mounted_catalogs:?}"
    );
    let sample_schemas = query_rows(&ctx, "SHOW SCHEMAS FROM sample");
    assert_eq!(
        sample_schemas,
        ["market", "telemetry", "tpch"]
            .into_iter()
            .map(|ns| vec![
                ScalarValue::Utf8("sample".into()),
                ScalarValue::Utf8(ns.into())
            ])
            .collect::<Vec<_>>()
    );
}

#[test]
fn copy_to_csv_honors_delimiter_header_and_quote_symmetrically() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();

    let pipe_csv = dir.path().join("pipe.csv");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1 AS id, 'a|b' AS label UNION ALL SELECT 2, 'c,d' ORDER BY id) \
         TO '{}' (FORMAT csv, delimiter = '|', header = true)",
        pipe_csv.display()
    ))
    .unwrap();
    let raw = std::fs::read_to_string(&pipe_csv).unwrap();
    assert_eq!(raw, "id|label\n1|\"a|b\"\n2|c,d\n");

    let no_header_csv = dir.path().join("nohdr.csv");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 1 AS id, 'a''b|c' AS label) \
         TO '{}' (FORMAT csv, delimiter = '|', header = false, quote = '''')",
        no_header_csv.display()
    ))
    .unwrap();
    let raw_nohdr = std::fs::read_to_string(&no_header_csv).unwrap();
    assert_eq!(raw_nohdr, "1|'a''b|c'\n");

    let tsv_csv = dir.path().join("tab.csv");
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT 7 AS id, 'hello' AS label) \
         TO '{}' (FORMAT csv, delimiter = '\\t')",
        tsv_csv.display()
    ))
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(&tsv_csv).unwrap(),
        "id\tlabel\n7\thello\n"
    );

    // Round-trip pipe.csv into a writable table via COPY FROM with the exact same options.
    let target_dir = dir.path().join("rt_target");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE csv_rt (id BIGINT, label VARCHAR) USING ICEBERG LOCATION '{}'",
        target_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY csv_rt FROM '{}' (FORMAT csv, delimiter = '|', header = true)",
        pipe_csv.display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(&ctx, "SELECT id, label FROM csv_rt ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a|b".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("c,d".into())],
        ]
    );
}

#[test]
fn create_table_using_csv_preserves_options_on_reopen_select_and_insert() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();

    let table_dir = dir.path().join("pipe_tbl");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE pipe_tbl USING CSV LOCATION '{}' WITH (delimiter = '|', header = true, quote = '''') AS \
         SELECT 1 AS id, 'a|b' AS label UNION ALL SELECT 2 AS id, 'c''d' AS label",
        table_dir.display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(&ctx, "SELECT id, label FROM pipe_tbl ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a|b".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("c'd".into())],
        ]
    );

    ctx.execute_etl_sql("INSERT INTO pipe_tbl VALUES (3, 'e|f''g')")
        .unwrap();
    assert_eq!(
        query_rows(&ctx, "SELECT id, label FROM pipe_tbl ORDER BY id"),
        vec![
            vec![ScalarValue::Int64(1), ScalarValue::Utf8("a|b".into())],
            vec![ScalarValue::Int64(2), ScalarValue::Utf8("c'd".into())],
            vec![ScalarValue::Int64(3), ScalarValue::Utf8("e|f'g".into())],
        ]
    );

    let nohdr_dir = dir.path().join("nohdr_tbl");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE nohdr_tbl USING CSV LOCATION '{}' WITH (delimiter = '|', header = false) AS \
         SELECT 10 AS id, 'x|y' AS label",
        nohdr_dir.display()
    ))
    .unwrap();
    assert_eq!(
        query_rows(&ctx, "SELECT column0, column1 FROM nohdr_tbl"),
        vec![vec![
            ScalarValue::Int64(10),
            ScalarValue::Utf8("x|y".into()),
        ]]
    );
    ctx.execute_etl_sql("INSERT INTO nohdr_tbl VALUES (20, 'z|w')")
        .unwrap();
    assert_eq!(
        query_rows(
            &ctx,
            "SELECT column0, column1 FROM nohdr_tbl ORDER BY column0"
        ),
        vec![
            vec![ScalarValue::Int64(10), ScalarValue::Utf8("x|y".into())],
            vec![ScalarValue::Int64(20), ScalarValue::Utf8("z|w".into())],
        ]
    );
}
